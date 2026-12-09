"""Incremental extraction from Socrata (SODA) APIs into a landing volume, as raw NDJSON.

How a run works (``land_incremental``):

1. **Window.** A state file ``<landing_root>/_state/watermark.json`` holds the newest incremental value landed so far.
   With a watermark, the run pulls records modified after ``watermark - overlap_hours`` (late updates aren't missed;
   the overlap's duplicates are removed in silver). Without one, it backfills ``backfill_days``.
2. **Keyset paging.** Pages are requested as "rows after the last (incremental value, key) seen", ordered by both.
   Unlike ``$offset`` paging this can't skip rows when records are updated (and so re-sorted) during the run.
3. **Landing.** Each page is written as one NDJSON file under ``ingest_date=YYYY-MM-DD/`` (UTC), named after the audit
   task_run_id so bronze's ``_source_file`` links back to the audit row.
4. **Watermark.** Written only after every page has landed. A failed run leaves it unchanged, so a retry simply pulls
   the same window again.

Socrata timestamps are *floating* (source-local time, no zone) strings like ``2026-12-07T00:13:34.000``; they are kept
as strings and compared as strings, which is safe because the format is fixed-width.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import time
import uuid
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from typing import Any
from zoneinfo import ZoneInfo

__all__ = [
    "LandResult",
    "SocrataSource",
    "Window",
    "advance_watermark",
    "compute_window",
    "fetch_page",
    "iter_pages",
    "keyset_where",
    "land_incremental",
    "read_watermark",
    "write_watermark",
]

SOCRATA_TS_FORMAT = "%Y-%m-%dT%H:%M:%S.000"
RETRY_STATUS = frozenset({429, 500, 502, 503, 504})
MAX_BACKOFF_SECONDS = 60

HttpGet = Callable[..., Any]  # requests.get-compatible: get(url, params=..., headers=..., timeout=...)


@dataclass(frozen=True)
class SocrataSource:
    """What to pull. Adding a Socrata dataset should only need a new instance of this."""

    name: str  # e.g. chicago_311; also the landing folder name
    url: str  # https://<portal>/resource/<dataset-id>.json
    incremental_column: str  # modified-date column used for the window and paging
    key_column: str  # unique id, the tie-breaker for stable paging
    timezone: str = "America/Chicago"  # zone of the portal's floating timestamps


@dataclass(frozen=True)
class Window:
    load_mode: str  # "backfill" or "incremental"
    since: str  # pull rows with incremental_column > since (source-local floating timestamp)
    watermark_before: str | None


@dataclass
class FetchStats:
    api_calls: int = 0
    api_retries: int = 0


@dataclass
class LandResult:
    window: Window
    window_end: str
    watermark_after: str | None
    rows: int = 0
    files: int = 0
    bytes: int = 0
    api_calls: int = 0
    api_retries: int = 0
    paths: list[str] = field(default_factory=list)


# --- window and watermark ------------------------------------------------------------------------------------------


def compute_window(watermark: str | None, *, backfill_days: int, overlap_hours: int, now_local: dt.datetime) -> Window:
    """Backfill from ``now_local - backfill_days``, or go back ``overlap_hours`` from the watermark."""
    if watermark:
        since = _parse_floating(watermark) - dt.timedelta(hours=overlap_hours)
        return Window("incremental", since.strftime(SOCRATA_TS_FORMAT), watermark)
    since = now_local.replace(tzinfo=None) - dt.timedelta(days=backfill_days)
    return Window("backfill", since.strftime(SOCRATA_TS_FORMAT), None)


def advance_watermark(current: str | None, candidate: str | None) -> str | None:
    """The watermark only moves forward."""
    if candidate is None:
        return current
    if current is None:
        return candidate
    return max(current, candidate)


def read_watermark(state_path: str) -> str | None:
    if not os.path.exists(state_path):
        return None
    with open(state_path) as f:
        return json.load(f).get("watermark")


def write_watermark(state_path: str, watermark: str, *, task_run_id: str, now_utc: dt.datetime) -> None:
    """Write via a temp file + rename so a half-written state file is never read."""
    os.makedirs(os.path.dirname(state_path), exist_ok=True)
    tmp = f"{state_path}.tmp"
    with open(tmp, "w") as f:
        json.dump({"watermark": watermark, "updated_at": now_utc.isoformat(), "task_run_id": task_run_id}, f)
    os.replace(tmp, state_path)


# --- HTTP ------------------------------------------------------------------------------------------------------------


def keyset_where(source: SocrataSource, since: str, after: tuple[str, str] | None = None) -> str:
    """SoQL ``$where`` for the next page: everything after ``since``, or after the last (value, key) seen."""
    col, key = source.incremental_column, source.key_column
    if after is None:
        return f"{col} > {_soql_text(since)}"
    value, key_value = after
    return f"{col} > {_soql_text(value)} OR ({col} = {_soql_text(value)} AND {key} > {_soql_text(key_value)})"


def fetch_page(
    get: HttpGet,
    url: str,
    params: Mapping[str, Any],
    headers: Mapping[str, str],
    *,
    stats: FetchStats,
    max_retries: int = 5,
    timeout: int = 60,
    sleep: Callable[[float], None] = time.sleep,
) -> list[dict[str, Any]]:
    """GET one page; retry 429/5xx and network errors with exponential backoff (honours Retry-After)."""
    last_problem = ""
    for attempt in range(1, max_retries + 1):
        stats.api_calls += 1
        try:
            response = get(url, params=dict(params), headers=dict(headers), timeout=timeout)
        except OSError as exc:  # requests' exceptions subclass OSError
            last_problem, wait = f"{type(exc).__name__}: {exc}", _backoff(attempt)
        else:
            if response.status_code == 200:
                return response.json()
            if response.status_code not in RETRY_STATUS:
                response.raise_for_status()
                raise RuntimeError(f"Unexpected HTTP {response.status_code} from {url}")
            last_problem = f"HTTP {response.status_code}: {str(getattr(response, 'text', ''))[:200]}"
            wait = _retry_after(response) or _backoff(attempt)
        if attempt < max_retries:
            stats.api_retries += 1
            print(f"Attempt {attempt}/{max_retries} failed ({last_problem}); retrying in {wait}s")
            sleep(wait)
    raise RuntimeError(f"Gave up after {max_retries} attempts: {last_problem}")


def iter_pages(
    source: SocrataSource,
    since: str,
    *,
    get: HttpGet,
    headers: Mapping[str, str],
    page_size: int,
    stats: FetchStats,
    **fetch_kwargs: Any,
) -> Iterator[list[dict[str, Any]]]:
    """Yield pages in (incremental_column, key_column) order until a short or empty page."""
    after: tuple[str, str] | None = None
    order = f"{source.incremental_column} ASC, {source.key_column} ASC"
    while True:
        params = {"$where": keyset_where(source, since, after), "$order": order, "$limit": page_size}
        rows = fetch_page(get, source.url, params, headers, stats=stats, **fetch_kwargs)
        if not rows:
            return
        yield rows
        if len(rows) < page_size:
            return
        last = rows[-1]
        try:
            after = (last[source.incremental_column], last[source.key_column])
        except KeyError as exc:
            raise ValueError(f"Last row of a page has no {exc}; can't continue keyset paging") from exc


# --- landing ---------------------------------------------------------------------------------------------------------


def land_incremental(
    source: SocrataSource,
    *,
    landing_root: str,
    headers: Mapping[str, str],
    page_size: int = 5000,
    backfill_days: int = 7,
    overlap_hours: int = 6,
    run: Any = None,
    get: HttpGet | None = None,
    now_utc: dt.datetime | None = None,
    **fetch_kwargs: Any,
) -> LandResult:
    """Land everything new since the watermark. ``run`` is an optional ``AuditRun`` that receives values/counters."""
    get = get or _requests_get()
    now_utc = now_utc or dt.datetime.now(dt.UTC)
    now_local = now_utc.astimezone(ZoneInfo(source.timezone))
    task_run_id = run.context.task_run_id if run is not None else f"local-{uuid.uuid4()}"
    state_path = f"{landing_root}/_state/watermark.json"

    before = read_watermark(state_path)
    window = compute_window(before, backfill_days=backfill_days, overlap_hours=overlap_hours, now_local=now_local)
    result = LandResult(window=window, window_end=now_local.strftime(SOCRATA_TS_FORMAT), watermark_after=before)
    if run is not None:
        run.set(
            load_mode=window.load_mode,
            window_start=window.since,
            window_end=result.window_end,
            watermark_before=before,
            metrics={"page_size": page_size, "overlap_hours": overlap_hours, "backfill_days": backfill_days},
        )
    print(
        f"{source.name}: {window.load_mode}, watermark={before}, pulling {source.incremental_column} > {window.since}"
    )

    out_dir = f"{landing_root}/ingest_date={now_utc:%Y-%m-%d}"
    prefix = f"{now_utc:%Y%m%dT%H%M%SZ}_{task_run_id}"
    stats = FetchStats()
    newest = before
    try:
        pages = iter_pages(
            source, window.since, get=get, headers=headers, page_size=page_size, stats=stats, **fetch_kwargs
        )
        for page_no, rows in enumerate(pages, start=1):
            path = f"{out_dir}/{prefix}_p{page_no:04d}.json"
            n_bytes = _write_ndjson(path, rows)
            result.rows += len(rows)
            result.files += 1
            result.bytes += n_bytes
            result.paths.append(path)
            newest = advance_watermark(newest, _max_value(rows, source.incremental_column))
            if run is not None:
                run.add(rows_read=len(rows), rows_written=len(rows), files_written=1, bytes_written=n_bytes)
            print(f"Page {page_no}: {len(rows):,} rows -> {path}")
    finally:
        result.api_calls, result.api_retries = stats.api_calls, stats.api_retries
        if run is not None:
            run.add(api_calls=stats.api_calls, api_retries=stats.api_retries)

    # Only reached when every page landed.
    if newest is not None and newest != before:
        write_watermark(state_path, newest, task_run_id=task_run_id, now_utc=now_utc)
        print(f"Watermark: {before} -> {newest}")
    result.watermark_after = newest
    if run is not None:
        run.set(watermark_after=newest)
    print(f"Landed {result.rows:,} rows in {result.files} file(s), {result.api_calls} API call(s)")
    return result


# --- internals -------------------------------------------------------------------------------------------------------


def _write_ndjson(path: str, rows: list[dict[str, Any]]) -> int:
    """One JSON record per line. On object storage the file appears only once fully uploaded (on close)."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    data = "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows).encode("utf-8")
    with open(path, "wb") as f:
        f.write(data)
    return len(data)


def _max_value(rows: list[dict[str, Any]], column: str) -> str | None:
    values = [row[column] for row in rows if row.get(column)]
    return max(values) if values else None


def _parse_floating(value: str) -> dt.datetime:
    return dt.datetime.strptime(value[:19], "%Y-%m-%dT%H:%M:%S")


def _soql_text(value: str) -> str:
    """Quote a SoQL text literal (single quotes doubled)."""
    return "'" + str(value).replace("'", "''") + "'"


def _backoff(attempt: int) -> int:
    return min(2**attempt, MAX_BACKOFF_SECONDS)


def _retry_after(response: Any) -> int | None:
    value = (getattr(response, "headers", None) or {}).get("Retry-After")
    return min(int(value), MAX_BACKOFF_SECONDS) if value and str(value).isdigit() else None


def _requests_get() -> HttpGet:
    import requests  # preinstalled on Databricks; imported lazily so tests don't need it

    return requests.get
