"""Unit tests for city_lakehouse.ingest.socrata. No network: HTTP is a scripted fake, the volume is tmp_path."""

import datetime as dt
import json

import pytest

from city_lakehouse.common.audit import AuditRun, read_run_context
from city_lakehouse.ingest import socrata
from city_lakehouse.ingest.socrata import (
    FetchStats,
    SocrataSource,
    advance_watermark,
    compute_window,
    fetch_page,
    iter_pages,
    keyset_where,
    land_incremental,
)

SOURCE = SocrataSource(
    name="chicago_311",
    url="https://example.test/resource/abcd-1234.json",
    incremental_column="last_modified_date",
    key_column="sr_number",
)
# 2026-12-08 18:00 UTC = 12:00 in Chicago (CST, UTC-6)
NOW_UTC = dt.datetime(2026, 12, 8, 18, 0, tzinfo=dt.UTC)


class FakeResponse:
    def __init__(self, status_code=200, body=None, headers=None):
        self.status_code = status_code
        self._body = body if body is not None else []
        self.headers = headers or {}
        self.text = json.dumps(self._body)

    def json(self):
        return self._body

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class FakeApi:
    """Returns scripted responses in order and records every request's params."""

    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def __call__(self, url, params=None, headers=None, timeout=None):
        self.calls.append(params)
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def rows(*specs):
    return [{"sr_number": sr, "last_modified_date": ts, "status": "Open"} for sr, ts in specs]


# --- window and watermark ------------------------------------------------------------------------------------------


def test_backfill_window_uses_source_local_time():
    now_local = NOW_UTC.astimezone(dt.timezone(dt.timedelta(hours=-6)))
    w = compute_window(None, backfill_days=7, overlap_hours=6, now_local=now_local)
    assert (w.load_mode, w.since, w.watermark_before) == ("backfill", "2026-12-01T12:00:00.000", None)


def test_incremental_window_subtracts_overlap():
    w = compute_window("2026-12-07T00:13:34.000", backfill_days=7, overlap_hours=6, now_local=NOW_UTC)
    assert (w.load_mode, w.since) == ("incremental", "2026-12-06T18:13:34.000")


def test_watermark_only_moves_forward():
    assert advance_watermark(None, "a") == "a"
    assert advance_watermark("b", "a") == "b"
    assert advance_watermark("b", "c") == "c"
    assert advance_watermark("b", None) == "b"


def test_keyset_where():
    assert keyset_where(SOURCE, "2026-12-01T00:00:00.000") == "last_modified_date > '2026-12-01T00:00:00.000'"
    assert keyset_where(SOURCE, "ignored", ("2026-12-02T10:00:00.000", "SR26-1")) == (
        "last_modified_date > '2026-12-02T10:00:00.000' OR "
        "(last_modified_date = '2026-12-02T10:00:00.000' AND sr_number > 'SR26-1')"
    )
    assert keyset_where(SOURCE, "x' OR '1'='1") == "last_modified_date > 'x'' OR ''1''=''1'"


# --- fetch_page ------------------------------------------------------------------------------------------------------


def test_fetch_retries_429_then_succeeds():
    api = FakeApi(
        FakeResponse(429, headers={"Retry-After": "3"}), FakeResponse(503), FakeResponse(200, rows(("1", "t")))
    )
    waits, stats = [], FetchStats()
    result = fetch_page(api, SOURCE.url, {}, {}, stats=stats, sleep=waits.append)
    assert result == rows(("1", "t"))
    assert (stats.api_calls, stats.api_retries) == (3, 2)
    assert waits == [3, 4]  # Retry-After honoured, then exponential backoff (2**2)


def test_fetch_retries_network_errors():
    api = FakeApi(ConnectionError("reset"), FakeResponse(200, []))
    stats = FetchStats()
    assert fetch_page(api, SOURCE.url, {}, {}, stats=stats, sleep=lambda s: None) == []
    assert stats.api_retries == 1


def test_fetch_does_not_retry_client_errors():
    api = FakeApi(FakeResponse(403))
    with pytest.raises(RuntimeError, match="403"):
        fetch_page(api, SOURCE.url, {}, {}, stats=FetchStats(), sleep=lambda s: None)
    assert len(api.calls) == 1


def test_fetch_gives_up():
    api = FakeApi(*[FakeResponse(500)] * 3)
    stats = FetchStats()
    with pytest.raises(RuntimeError, match="Gave up after 3 attempts: HTTP 500"):
        fetch_page(api, SOURCE.url, {}, {}, stats=stats, max_retries=3, sleep=lambda s: None)
    assert (stats.api_calls, stats.api_retries) == (3, 2)


# --- iter_pages ------------------------------------------------------------------------------------------------------


def test_keyset_paging_follows_last_row_and_stops_on_short_page():
    api = FakeApi(
        FakeResponse(200, rows(("A", "t1"), ("B", "t2"))),
        FakeResponse(200, rows(("C", "t2"), ("D", "t3"))),
        FakeResponse(200, rows(("E", "t4"))),
    )
    pages = list(iter_pages(SOURCE, "t0", get=api, headers={}, page_size=2, stats=FetchStats()))
    assert [len(p) for p in pages] == [2, 2, 1]
    assert api.calls[0]["$where"] == "last_modified_date > 't0'"
    assert api.calls[1]["$where"] == "last_modified_date > 't2' OR (last_modified_date = 't2' AND sr_number > 'B')"
    assert api.calls[2]["$where"].endswith("sr_number > 'D')")
    assert all(c["$order"] == "last_modified_date ASC, sr_number ASC" and "$offset" not in c for c in api.calls)


def test_paging_stops_on_empty_page_after_full_page():
    api = FakeApi(FakeResponse(200, rows(("A", "t1"), ("B", "t2"))), FakeResponse(200, []))
    pages = list(iter_pages(SOURCE, "t0", get=api, headers={}, page_size=2, stats=FetchStats()))
    assert len(pages) == 1 and len(api.calls) == 2


# --- land_incremental --------------------------------------------------------------------------------------------------


def make_run(events):
    ctx = read_run_context(None, catalog="workspace", ops_schema="ops")
    return AuditRun(
        ctx, pipeline_layer="landing", source_name="chicago_311", target_object="x", write_event=events.append
    )


def test_first_run_backfills_lands_ndjson_and_writes_watermark(tmp_path):
    root = str(tmp_path / "chicago_311")
    api = FakeApi(
        FakeResponse(200, rows(("A", "2026-12-07T00:00:01.000"), ("B", "2026-12-07T00:00:02.000"))),
        FakeResponse(200, rows(("C", "2026-12-07T00:00:03.000"))),
    )
    events = []
    run = make_run(events)

    result = land_incremental(SOURCE, landing_root=root, headers={}, page_size=2, run=run, get=api, now_utc=NOW_UTC)

    assert (result.rows, result.files, result.api_calls) == (3, 2, 2)
    assert result.window.load_mode == "backfill"
    assert result.watermark_after == "2026-12-07T00:00:03.000"
    files = sorted((tmp_path / "chicago_311" / "ingest_date=2026-12-08").iterdir())
    assert [f.name.endswith(f"_p000{i}.json") for i, f in enumerate(files, 1)] == [True, True]
    assert run.context.task_run_id in files[0].name
    lines = files[0].read_text().splitlines()
    assert [json.loads(line)["sr_number"] for line in lines] == ["A", "B"]
    assert result.bytes == sum(f.stat().st_size for f in files)
    state = json.loads((tmp_path / "chicago_311" / "_state" / "watermark.json").read_text())
    assert state["watermark"] == "2026-12-07T00:00:03.000"

    run._emit("END", "SUCCEEDED")
    end = events[-1]
    assert (end["load_mode"], end["window_start"], end["watermark_after"]) == (
        "backfill",
        "2026-12-01T12:00:00.000",
        "2026-12-07T00:00:03.000",
    )
    assert (end["rows_read"], end["rows_written"], end["files_written"], end["api_calls"]) == (3, 3, 2, 2)


def test_second_run_is_incremental_from_watermark_minus_overlap(tmp_path):
    root = str(tmp_path)
    socrata.write_watermark(
        f"{root}/_state/watermark.json", "2026-12-07T10:00:00.000", task_run_id="x", now_utc=NOW_UTC
    )
    api = FakeApi(FakeResponse(200, rows(("Z", "2026-12-07T11:00:00.000"))))

    result = land_incremental(SOURCE, landing_root=root, headers={}, page_size=10, get=api, now_utc=NOW_UTC)

    assert result.window.load_mode == "incremental"
    assert api.calls[0]["$where"] == "last_modified_date > '2026-12-07T04:00:00.000'"
    assert socrata.read_watermark(f"{root}/_state/watermark.json") == "2026-12-07T11:00:00.000"


def test_no_new_rows_lands_nothing_and_keeps_watermark(tmp_path):
    root = str(tmp_path)
    socrata.write_watermark(
        f"{root}/_state/watermark.json", "2026-12-07T10:00:00.000", task_run_id="x", now_utc=NOW_UTC
    )

    result = land_incremental(
        SOURCE, landing_root=root, headers={}, get=FakeApi(FakeResponse(200, [])), now_utc=NOW_UTC
    )

    assert (result.rows, result.files) == (0, 0)
    assert result.watermark_after == "2026-12-07T10:00:00.000"
    assert not (tmp_path / "ingest_date=2026-12-08").exists()


def test_failure_mid_run_keeps_watermark_and_still_counts_api_calls(tmp_path):
    root = str(tmp_path)
    api = FakeApi(
        FakeResponse(200, rows(("A", "2026-12-07T00:00:01.000"), ("B", "2026-12-07T00:00:02.000"))), FakeResponse(403)
    )
    events = []
    run = make_run(events)

    with pytest.raises(RuntimeError):
        land_incremental(SOURCE, landing_root=root, headers={}, page_size=2, run=run, get=api, now_utc=NOW_UTC)

    assert socrata.read_watermark(f"{root}/_state/watermark.json") is None
    assert run.counters["api_calls"] == 2 and run.counters["files_written"] == 1
