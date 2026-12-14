from __future__ import annotations

import re
import time
from collections.abc import Iterable
from http.client import HTTPException
from math import isfinite
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import urlopen

from src.base.log_config import get_logger
from src.prefilter.dns_capture import ClickHouseDNSAllowlistCapture

logger = get_logger("log_filtering.prefilter")
DNS_LABEL = re.compile(r"[a-z0-9_](?:[a-z0-9_-]{0,61}[a-z0-9_])?")
MAX_FEED_BYTES = 16 * 1024 * 1024


def normalize_domain(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    name = value.strip().removesuffix(".").lower()
    if not name.isascii():
        try:
            name = name.encode("idna").decode("ascii")
        except UnicodeError:
            return None
    if len(name) <= 253 and all(
        DNS_LABEL.fullmatch(label) for label in name.split(".")
    ):
        return name
    return None


def read_rules(lines: Iterable[str], source: str | Path) -> set[str] | None:
    """Skip malformed entries and return None if every entry was malformed."""
    rules = set()
    invalid_count = 0
    first_invalid_line = None
    for number, line in enumerate(lines, start=1):
        entry = line.partition("#")[0].strip()
        if not entry:
            continue
        domain = normalize_domain(entry.removeprefix("*."))
        if domain is None:
            invalid_count += 1
            first_invalid_line = first_invalid_line or number
            continue
        rules.add(f"*.{domain}" if entry.startswith("*.") else domain)

    if invalid_count:
        logger.warning(
            "Skipped %d invalid DNS allowlist entries in %s (first at line %d)",
            invalid_count,
            source,
            first_invalid_line,
        )
    return rules if rules or not invalid_count else None


def matches_rule(domain: str, rules: set[str]) -> bool:
    if domain in rules:
        return True
    while "." in domain:
        domain = domain.partition(".")[2]
        if domain in rules or f"*.{domain}" in rules:
            return True
    return False


class DNSAllowlist:
    def __init__(self, settings: dict):
        self.file_rules = set()
        for path in settings.get("files", []):
            with open(path, encoding="utf-8-sig", errors="replace") as stream:
                self.file_rules.update(read_rules(stream, path) or ())

        self.urls = settings.get("urls", [])
        for url in self.urls:
            parsed = urlsplit(url)
            if parsed.scheme not in {"http", "https"} or not parsed.hostname:
                raise ValueError("DNS allowlist feeds must have an HTTP or HTTPS URL")
        self.remote_rules = {}
        minutes = settings.get("refresh_minutes", 60)
        if (
            isinstance(minutes, bool)
            or not isinstance(minutes, (int, float))
            or not isfinite(minutes * 60)
            or minutes <= 0
        ):
            raise ValueError("DNS allowlist refresh_minutes must be a positive number")
        self.refresh_seconds = minutes * 60
        self.next_refresh = 0.0
        self.rules = self.file_rules.copy()

        capture = settings.get("capture")
        self.capture = ClickHouseDNSAllowlistCapture(capture) if capture else None

    def refresh(self) -> None:
        self.refresh_online_rules()
        if self.capture is not None:
            self.capture.refresh()

    def refresh_online_rules(self) -> None:
        if not self.urls or time.monotonic() < self.next_refresh:
            return
        self.next_refresh = time.monotonic() + self.refresh_seconds

        for url in self.urls:
            try:
                with urlopen(url, timeout=5) as response:
                    data = response.read(MAX_FEED_BYTES + 1)
                if len(data) > MAX_FEED_BYTES:
                    raise ValueError("DNS allowlist feed exceeds the 16 MiB limit")
                rules = read_rules(
                    data.decode("utf-8-sig", errors="replace").splitlines(), url
                )
                if rules is not None:
                    self.remote_rules[url] = rules
            except (OSError, ValueError, HTTPException) as exc:
                logger.warning("Could not refresh DNS allowlist feed %s: %s", url, exc)

        self.rules = self.file_rules.union(*self.remote_rules.values())

    def match(self, loglines: list[dict]) -> list[bool]:
        domains = [normalize_domain(logline.get("domain_name")) for logline in loglines]
        captured = (
            self.capture.match(
                [
                    (domain, logline.get("ts"))
                    for domain, logline in zip(domains, loglines)
                    if domain is not None
                ]
            )
            if self.capture
            else set()
        )
        return [
            domain is not None
            and (domain in captured or matches_rule(domain, self.rules))
            for domain in domains
        ]
