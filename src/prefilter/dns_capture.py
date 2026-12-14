from __future__ import annotations

import time
from datetime import datetime, timezone
from math import isfinite

from clickhouse_connect.cc_sqlalchemy.dialect import ClickHouseDialect
from clickhouse_connect.driver.exceptions import ClickHouseError
from sqlalchemy import bindparam, column, select, table

from src.base.clickhouse_client import create_clickhouse_client
from src.base.log_config import get_logger

logger = get_logger("log_filtering.prefilter")
CAPTURE_TABLE = "dns_allowlist_capture_domains"
CAPTURE_COLUMNS = ("capture_name", "window_start_us", "window_end_us", "domain")
MICROSECONDS_PER_SECOND = 1_000_000
_CAPTURE_DOMAINS = table(CAPTURE_TABLE, *(column(name) for name in CAPTURE_COLUMNS))
_CLICKHOUSE_DIALECT = ClickHouseDialect(paramstyle="pyformat")


def _event_timestamp(value: object) -> float | None:
    try:
        timestamp = datetime.fromisoformat(value) if isinstance(value, str) else value
        if not isinstance(timestamp, datetime):
            return None
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)
        return timestamp.timestamp()
    except (ValueError, OverflowError):
        return None


class ClickHouseDNSAllowlistCapture:
    """Store a named capture centrally and match against selected baselines."""

    def __init__(self, settings: dict):

        self.connection_errors = (ClickHouseError, OSError)
        if "database" in settings:
            raise ValueError(
                "DNS allowlist capture uses ClickHouse. Configure capture.name."
            )
        name = settings.get("name")
        if "name" in settings and (not isinstance(name, str) or not name.strip()):
            raise ValueError("DNS allowlist capture name must be a nonempty string")
        self.name = name.strip() if name else None
        names = settings.get("names", [])
        if not isinstance(names, list) or any(
            not isinstance(item, str) or not item.strip() for item in names
        ):
            raise ValueError(
                "DNS allowlist capture.names must be a list of nonempty strings"
            )
        self.all_baselines = settings.get("all_baselines", False)
        if not isinstance(self.all_baselines, bool):
            raise ValueError("DNS allowlist capture.all_baselines must be a boolean")
        if self.all_baselines and names:
            raise ValueError(
                "Choose capture.names or capture.all_baselines for the DNS allowlist"
            )
        self.names = list(dict.fromkeys(item.strip() for item in names))
        if self.name is not None and self.name not in self.names:
            self.names.append(self.name)
        if not self.names and not self.all_baselines:
            raise ValueError(
                "Configure capture.name, capture.names, or capture.all_baselines for the DNS allowlist"
            )

        minutes = settings.get("minutes", 0)
        if (
            isinstance(minutes, bool)
            or not isinstance(minutes, (int, float))
            or not isfinite(minutes * 60)
            or minutes < 0
        ):
            raise ValueError(
                "DNS allowlist capture minutes must be a nonnegative number"
            )
        self.window = None
        if minutes:
            if self.name is None:
                raise ValueError("DNS allowlist capture.name is required when learning")
            start = _event_timestamp(settings.get("start_at"))
            if start is None:
                raise ValueError(
                    "A shared DNS allowlist capture requires an ISO 8601 start_at"
                )
            self.window = (
                round(start * MICROSECONDS_PER_SECOND),
                round((start + minutes * 60) * MICROSECONDS_PER_SECOND),
            )

        interval = settings.get("refresh_seconds", 30)
        if (
            isinstance(interval, bool)
            or not isinstance(interval, (int, float))
            or not isfinite(interval)
            or interval <= 0
        ):
            raise ValueError(
                "DNS allowlist capture refresh_seconds must be a positive number"
            )
        self.refresh_seconds = interval
        self.next_refresh = None
        self.domains = set()
        self.capture_domains = set()
        self.client = None

        statement = select(_CAPTURE_DOMAINS).distinct()
        if not self.all_baselines:
            statement = statement.where(
                _CAPTURE_DOMAINS.c.capture_name.in_(
                    bindparam("capture_names", self.names, expanding=True)
                )
            )
        self._baseline_query = statement.compile(
            dialect=_CLICKHOUSE_DIALECT, compile_kwargs={"render_postcompile": True}
        )

    def _connect(self):
        if self.client is None:
            self.client = create_clickhouse_client(query_retries=0)
        return self.client

    def _close_client(self) -> None:
        client, self.client = self.client, None
        if client is not None:
            client.close()

    def _load_domains(self) -> None:
        rows = (
            self._connect()
            .query(
                str(self._baseline_query),
                parameters=self._baseline_query.params or None,
            )
            .result_rows
        )
        windows = {}
        domains = set()
        capture_domains = set()
        for name, start, end, domain in rows:
            window = (start, end)
            active = self.window is not None and name == self.name
            if windows.setdefault(name, window) != window or (
                active and window != self.window
            ):
                raise ValueError(
                    f"DNS allowlist capture {name!r} has a different window. "
                    "Use a new capture name for a new window."
                )
            domains.add(domain)
            if active:
                capture_domains.add(domain)
        self.domains = domains
        self.capture_domains = capture_domains

    def refresh(self) -> None:
        now = time.monotonic()
        if self.next_refresh is not None and now < self.next_refresh:
            return
        self.next_refresh = now + self.refresh_seconds

        try:
            self._load_domains()
        except self.connection_errors as exc:
            self._close_client()
            selection = "all baselines" if self.all_baselines else ", ".join(self.names)
            logger.warning(
                "Could not refresh DNS allowlist captures for %s: %s", selection, exc
            )

    def match(self, queries: list[tuple[str, object]]) -> set[str]:
        if self.window and queries:
            start, end = self.window
            candidates = {
                domain
                for domain, value in queries
                if domain not in self.capture_domains
                and (timestamp := _event_timestamp(value)) is not None
                and start <= round(timestamp * MICROSECONDS_PER_SECOND) < end
            }
            if candidates:
                try:
                    if self.client is None:
                        self._load_domains()
                    new_domains = candidates - self.capture_domains
                    if new_domains:
                        self.client.insert(
                            CAPTURE_TABLE,
                            [(self.name, start, end, domain) for domain in new_domains],
                            column_names=CAPTURE_COLUMNS,
                            settings={"wait_for_async_insert": 1},
                        )
                        self.capture_domains.update(new_domains)
                        self.domains.update(new_domains)
                except self.connection_errors:
                    self._close_client()
                    raise

        return self.domains.intersection(domain for domain, _ in queries)
