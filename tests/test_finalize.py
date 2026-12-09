"""Unit tests for city_lakehouse.common.finalize (no Spark)."""

import datetime as dt
import re
from pathlib import Path

import pytest

from city_lakehouse.common import finalize
from city_lakehouse.common.audit import RunContext
from city_lakehouse.common.finalize import JobRunFailed, check_job_run, latest_attempts, summarize_job_run

T0 = dt.datetime(2026, 12, 8, 10, 0, 0)
CTX = RunContext(
    catalog="workspace",
    ops_schema="ops",
    job_id="111",
    job_run_id="222",
    task_run_id="999",
    job_name="ingest_chicago_311",
    task_key="finalize_audit",
    environment="dev",
    code_version="abc123",
    attempt_number=None,
)


def task(key, status, start_min=0, end_min=1, **extra):
    return {
        "task_key": key,
        "task_run_id": f"{key}-{start_min}",
        "status": status,
        "started_at": T0 + dt.timedelta(minutes=start_min),
        "ended_at": None if status == "NO_END_EVENT" else T0 + dt.timedelta(minutes=end_min),
        "error_class": extra.pop("error_class", None),
        "error_message": extra.pop("error_message", None),
        **extra,
    }


def test_all_succeeded():
    runs = [
        task("land_raw", "SUCCEEDED", 0, 2, rows_written=100),
        task("load_bronze", "SUCCEEDED", 2, 5, rows_written=100, rows_inserted=100),
    ]
    s = summarize_job_run(runs, CTX, trigger_type="PERIODIC", now=T0)

    assert s["status"] == "SUCCEEDED"
    assert (s["tasks_total"], s["tasks_succeeded"], s["tasks_failed"], s["tasks_no_end"]) == (2, 2, 0, 0)
    assert s["started_at"] == T0 and s["ended_at"] == T0 + dt.timedelta(minutes=5)
    assert s["duration_seconds"] == 300
    assert s["rows_written_total"] == 200 and s["rows_inserted_total"] == 100
    assert s["rows_updated_total"] is None  # no task reported it
    assert (s["job_run_id"], s["job_name"], s["trigger_type"], s["finalized_at"]) == (
        "222",
        "ingest_chicago_311",
        "PERIODIC",
        T0,
    )
    check_job_run(s, runs)  # does not raise


def test_skipped_counts_as_success():
    s = summarize_job_run([task("land_raw", "SKIPPED"), task("load_bronze", "SUCCEEDED")], CTX)
    assert s["status"] == "SUCCEEDED" and s["tasks_succeeded"] == 2


def test_one_failed_one_succeeded_is_partial_and_raises_with_details():
    runs = [
        task("land_raw", "SUCCEEDED"),
        task(
            "load_bronze",
            "FAILED",
            error_class="AnalysisException[TABLE_OR_VIEW_NOT_FOUND]",
            error_message="table x not found" + "!" * 1000,
        ),
    ]
    s = summarize_job_run(runs, CTX)
    assert s["status"] == "PARTIAL"
    assert (s["tasks_succeeded"], s["tasks_failed"]) == (1, 1)

    with pytest.raises(JobRunFailed) as info:
        check_job_run(s, runs)
    message = str(info.value)
    assert "is PARTIAL" in message
    assert "load_bronze: FAILED AnalysisException[TABLE_OR_VIEW_NOT_FOUND]: table x not found" in message
    assert "land_raw" not in message  # only failed tasks are listed
    assert len(message) < 600  # error messages are truncated


def test_all_failed_is_failed():
    s = summarize_job_run([task("a", "FAILED"), task("b", "FAILED")], CTX)
    assert s["status"] == "FAILED"
    with pytest.raises(JobRunFailed, match="is FAILED"):
        check_job_run(s, [])


def test_missing_end_counts_separately():
    runs = [task("land_raw", "SUCCEEDED"), task("load_bronze", "NO_END_EVENT", 2)]
    s = summarize_job_run(runs, CTX)
    assert s["status"] == "PARTIAL"
    assert (s["tasks_failed"], s["tasks_no_end"]) == (0, 1)
    with pytest.raises(JobRunFailed, match="load_bronze: NO_END_EVENT"):
        check_job_run(s, runs)


def test_no_audited_tasks_is_failed():
    s = summarize_job_run([], CTX)
    assert s["status"] == "FAILED" and s["tasks_total"] == 0
    assert s["started_at"] is None and s["duration_seconds"] is None
    with pytest.raises(JobRunFailed, match="no audited task runs"):
        check_job_run(s, [])


def test_finalize_task_itself_is_ignored():
    s = summarize_job_run([task("land_raw", "SUCCEEDED"), task("finalize_audit", "FAILED")], CTX)
    assert s["status"] == "SUCCEEDED" and s["tasks_total"] == 1


def test_repair_run_latest_attempt_wins():
    runs = [
        task("land_raw", "SUCCEEDED", 0, 1),
        task("load_bronze", "FAILED", 1, 2, rows_written=5),
        task("load_bronze", "SUCCEEDED", 30, 32, rows_written=100),  # repair attempt
    ]
    s = summarize_job_run(runs, CTX)
    assert s["status"] == "SUCCEEDED"
    assert s["tasks_total"] == 2
    assert s["rows_written_total"] == 100
    assert [r["started_at"] for r in latest_attempts(runs)] == [T0, T0 + dt.timedelta(minutes=30)]


def test_columns_match_create_audit_tables_sql():
    sql = (Path(__file__).parents[1] / "src" / "ops" / "create_audit_tables.sql").read_text()
    body = re.search(r"CREATE TABLE IF NOT EXISTS job_run_audit \((.*?)\n\)", sql, re.DOTALL).group(1)
    ddl_columns = [(n, t.lower()) for n, t in re.findall(r"^\s+(\w+)\s+(\w+)", body, re.MULTILINE)]
    assert list(finalize.JOB_RUN_AUDIT_COLUMNS) == ddl_columns


def test_summary_has_exactly_the_table_columns_in_order():
    s = summarize_job_run([task("a", "SUCCEEDED")], CTX)
    assert list(s) == [name for name, _ in finalize.JOB_RUN_AUDIT_COLUMNS]
