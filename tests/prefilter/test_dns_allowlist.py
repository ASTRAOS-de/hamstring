from io import BytesIO
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from src.prefilter.dns_allowlist import DNSAllowlist
from src.prefilter.dns_capture import CAPTURE_COLUMNS, CAPTURE_TABLE


def query(domain, ts="2024-01-01T10:00:00"):
    return {"domain_name": domain, "ts": ts}


def test_local_rules_match_parents_and_skip_invalid_lines(tmp_path, caplog):
    path = tmp_path / "approved.txt"
    path.write_bytes(
        b"# DNS rules\nExample.org.\nbad entry\n\xffmalformed.net\n*.trusted.org # children\n"
        b"_sip._tcp.example.net\n"
    )
    allowlist = DNSAllowlist({"files": [path]})

    assert allowlist.match(
        [
            query("Example.org."),
            query("a.b.example.org"),
            query("badexample.org"),
            query("example.org.other.org"),
            query("a.b.trusted.org"),
            query("trusted.org"),
            query("_SIP._TCP.Example.NET."),
            query(None),
        ]
    ) == [True, True, False, False, True, False, True, False]
    assert (
        f"Skipped 2 invalid DNS allowlist entries in {path} (first at line 3)"
        in caplog.text
    )


def test_remote_refresh_replaces_rules_and_retains_last_good_list_on_error(tmp_path):
    path = tmp_path / "approved.txt"
    path.write_text("local.example.org\n")
    url = "https://lists.example.org/approved.txt"
    allowlist = DNSAllowlist({"urls": [url], "files": [path], "refresh_minutes": 1})
    queries = [query(f"{name}.example.org") for name in ("local", "old", "new")]
    with (
        patch("src.prefilter.dns_allowlist.time.monotonic") as clock,
        patch(
            "src.prefilter.dns_allowlist.urlopen",
            side_effect=[
                OSError("offline at startup"),
                BytesIO(b"old.example.org\n"),
                OSError("offline during refresh"),
                BytesIO(b"<html>bad feed</html>"),
                BytesIO(b"bad entry\nnew.example.org\n"),
                BytesIO(b"# intentionally empty list\n"),
            ],
        ) as fetch,
    ):
        for seconds, expected in [
            (0, [True, False, False]),
            (60, [True, True, False]),
            (65, [True, True, False]),
            (120, [True, True, False]),
            (180, [True, True, False]),
            (240, [True, False, True]),
            (300, [True, False, False]),
        ]:
            clock.return_value = seconds
            allowlist.refresh_online_rules()
            assert allowlist.match(queries) == expected

    assert fetch.call_count == 6
    fetch.assert_called_with(url, timeout=5)


@pytest.fixture
def clickhouse_clients(monkeypatch):
    rows = set()
    clients = []

    def connect(*, query_retries):
        assert query_retries == 0
        client = Mock()
        client.insert.side_effect = lambda table, data, **kwargs: rows.update(data)

        def query_rows(sql, parameters):
            if parameters is None:
                assert "WHERE" not in sql
                return SimpleNamespace(result_rows=list(rows))
            assert " IN (" in sql
            return SimpleNamespace(
                result_rows=[row for row in rows if row[0] in parameters.values()]
            )

        client.query.side_effect = query_rows
        clients.append(client)
        return client

    monkeypatch.setattr("src.prefilter.dns_capture.create_clickhouse_client", connect)
    return clients


def shared_capture(**overrides):
    return DNSAllowlist(
        {
            "capture": {
                "name": "office-baseline",
                "start_at": "2024-01-01T11:00:00+01:00",
                "minutes": 1,
                **overrides,
            }
        }
    )


def test_shared_capture_configuration_requires_name_and_start_for_learning():
    with pytest.raises(ValueError, match="Configure capture.name"):
        DNSAllowlist({"capture": {"database": "capture.sqlite3", "minutes": 1}})
    with pytest.raises(ValueError, match="requires an ISO 8601 start_at"):
        DNSAllowlist({"capture": {"name": "office-baseline", "minutes": 1}})
    with pytest.raises(ValueError, match="capture.name is required when learning"):
        DNSAllowlist({"capture": {"names": ["office-baseline"], "minutes": 1}})
    with pytest.raises(ValueError, match="capture.names must be a list"):
        DNSAllowlist({"capture": {"names": "office-baseline"}})
    with pytest.raises(ValueError, match="capture.all_baselines must be a boolean"):
        DNSAllowlist({"capture": {"all_baselines": "true"}})
    with pytest.raises(
        ValueError, match="Choose capture.names or capture.all_baselines"
    ):
        DNSAllowlist({"capture": {"names": ["office-baseline"], "all_baselines": True}})
    DNSAllowlist({"capture": {"name": "office-baseline", "minutes": 0}})


def test_clickhouse_capture_is_shared_and_refreshed_by_independent_workers(
    clickhouse_clients,
):
    first = shared_capture()
    second = shared_capture()
    reader = shared_capture(minutes=0)
    with patch("src.prefilter.dns_capture.time.monotonic", return_value=0) as clock:
        first.refresh()
        second.refresh()
        reader.refresh()

        a = query("a.example.org", "2024-01-01T10:00:00")
        b = query("b.example.org", "2024-01-01T10:00:15")
        before = query("early.example.org", "2024-01-01T09:59:59")
        after = query("late.example.org", "2024-01-01T10:01:00")
        assert first.match([before, a, a, after]) == [False, True, True, False]
        assert second.match([b]) == [True]
        assert reader.match([a, b]) == [False, False]
        clock.return_value = 30
        reader.refresh()

        newcomer = shared_capture(minutes=0)
        newcomer.refresh()
        unrelated = shared_capture(name="other-baseline", minutes=0)
        unrelated.refresh()

    assert reader.match([a, b, after]) == [True, True, False]
    assert newcomer.match([a, b, query("child.a.example.org")]) == [True, True, False]
    assert unrelated.match([a, b]) == [False, False]
    for client in clickhouse_clients:
        client.command.assert_not_called()
    start = 1_704_103_200_000_000
    clickhouse_clients[0].insert.assert_called_once_with(
        CAPTURE_TABLE,
        [("office-baseline", start, start + 60_000_000, "a.example.org")],
        column_names=CAPTURE_COLUMNS,
        settings={"wait_for_async_insert": 1},
    )
    assert clickhouse_clients[2].query.call_count == 2
    assert clickhouse_clients[3].query.call_count == 1


def test_clickhouse_refresh_failure_keeps_the_current_allowlist(clickhouse_clients):
    writer = shared_capture()
    record = query("a.example.org")
    assert writer.match([record]) == [True]
    reader = shared_capture(minutes=0)
    with patch("src.prefilter.dns_capture.time.monotonic", return_value=0) as clock:
        reader.refresh()
        clickhouse_clients[1].query.side_effect = OSError(
            "ClickHouse temporarily unavailable"
        )
        clock.return_value = 30
        reader.refresh()
        assert reader.match([record]) == [True]
    clickhouse_clients[1].close.assert_called_once()


def test_clickhouse_capture_does_not_cache_a_failed_insert(clickhouse_clients):
    writer = shared_capture()
    writer.refresh()
    clickhouse_clients[0].insert.side_effect = OSError(
        "ClickHouse temporarily unavailable"
    )
    record = query("a.example.org")

    with pytest.raises(OSError, match="temporarily unavailable"):
        writer.match([record])
    assert writer.capture.domains == set()
    assert writer.match([record]) == [True]
    clickhouse_clients[1].insert.assert_called_once()


def test_clickhouse_capture_rejects_reuse_of_a_name_with_a_different_window(
    clickhouse_clients,
):
    writer = shared_capture()
    assert writer.match([query("a.example.org")]) == [True]
    conflicting = shared_capture(minutes=2)
    with pytest.raises(ValueError, match="different window"):
        conflicting.refresh()


def test_prefilters_can_reuse_one_baseline_or_combine_several(clickhouse_clients):
    a = shared_capture(name="pcap-a")
    b = shared_capture(name="office's pcap", start_at="2024-02-01T10:00:00Z")
    unrelated = shared_capture(name="another-baseline")
    queries = [
        query("from-a.example.org"),
        query("from-b.example.org", "2024-02-01T10:00:00"),
        query("unrelated.example.org"),
    ]
    for writer, record in zip([a, b, unrelated], queries):
        assert writer.match([record]) == [True]

    for names, expected in [
        (["pcap-a"], [True, False, False]),
        (["office's pcap"], [False, True, False]),
        (["pcap-a", "office's pcap"], [True, True, False]),
    ]:
        prefilter = DNSAllowlist({"capture": {"names": names}})
        prefilter.refresh()
        assert prefilter.match(queries) == expected
        clickhouse_clients[-1].query.assert_called_once()
        call = clickhouse_clients[-1].query.call_args
        assert all(name not in call.args[0] for name in names)
        assert list(call.kwargs["parameters"].values()) == names


def test_all_baselines_include_captures_added_after_startup(clickhouse_clients):
    a = shared_capture(name="pcap-a")
    b = shared_capture(name="pcap-b", start_at="2024-02-01T10:00:00Z")
    first = query("a.example.org")
    later = query("b.example.org", "2024-02-01T10:00:00")
    assert a.match([first]) == [True]

    reader = DNSAllowlist({"capture": {"all_baselines": True}})
    with patch("src.prefilter.dns_capture.time.monotonic", return_value=0) as clock:
        reader.refresh()
        assert reader.match([first, later]) == [True, False]
        assert b.match([later]) == [True]
        clock.return_value = 30
        reader.refresh()

    assert reader.match([first, later]) == [True, True]
    assert clickhouse_clients[1].query.call_count == 2


@pytest.mark.parametrize("selection", [{"names": ["pcap-a"]}, {"all_baselines": True}])
def test_learning_a_baseline_records_names_already_allowed_by_another(
    clickhouse_clients,
    selection,
):
    a = shared_capture(name="pcap-a")
    assert a.match([query("shared.example.org"), query("a-only.example.org")]) == [
        True,
        True,
    ]

    b = shared_capture(name="pcap-b", start_at="2024-02-01T10:00:00Z", **selection)
    b.refresh()
    assert b.match([query("shared.example.org", "2024-02-01T10:00:00")]) == [True]
    assert b.match([query("a-only.example.org")]) == [True]

    reader = shared_capture(name="pcap-b", minutes=0)
    reader.refresh()
    assert reader.match([query("shared.example.org"), query("a-only.example.org")]) == [
        True,
        False,
    ]
