"""Job-level audit summary: turns one job run's task runs (from v_task_runs) into a job_run_audit row.

Used by the ``finalize_audit`` notebook (src/ops/finalize_audit.py), the last task of every job. Everything above the
"Spark I/O" section is plain Python so it can be unit-tested without Spark.

Status rules (latest attempt per task_key, so a successful repair run counts as fixed):

- SUCCEEDED: every task ended SUCCEEDED or SKIPPED.
- PARTIAL:   at least one task FAILED or never wrote END, and at least one succeeded.
- FAILED:    no task succeeded, or no audited task runs were found at all (a wiring mistake).

Anything other than SUCCEEDED makes the finalize task raise ``JobRunFailed``. Databricks judges a job run by its leaf
tasks, and finalize_audit (``run_if: ALL_DONE``) is the leaf, so raising is what turns the run red.
"""

from __future__ import annotations

import datetime as dt
import uuid
from collections.abc import Iterable, Mapping
from typing import Any

from city_lakehouse.common.audit import RunContext, _quote_name

__all__ = [
    "FINALIZE_TASK_KEY",
    "JobRunFailed",
    "check_job_run",
    "failure_message",
    "latest_attempts",
    "read_task_runs",
    "spark_job_run_writer",
    "summarize_job_run",
]

FINALIZE_TASK_KEY = "finalize_audit"

# Columns of job_run_audit in table order; tests/test_finalize.py checks them against create_audit_tables.sql.
JOB_RUN_AUDIT_COLUMNS: tuple[tuple[str, str], ...] = (
    ("audit_id", "string"),
    ("job_id", "string"),
    ("job_run_id", "string"),
    ("job_name", "string"),
    ("environment", "string"),
    ("code_version", "string"),
    ("trigger_type", "string"),
    ("started_at", "timestamp"),
    ("ended_at", "timestamp"),
    ("duration_seconds", "bigint"),
    ("status", "string"),
    ("tasks_total", "int"),
    ("tasks_succeeded", "int"),
    ("tasks_failed", "int"),
    ("tasks_no_end", "int"),
    ("rows_written_total", "bigint"),
    ("rows_inserted_total", "bigint"),
    ("rows_updated_total", "bigint"),
    ("rows_deleted_total", "bigint"),
    ("finalized_at", "timestamp"),
)
JOB_RUN_AUDIT_DDL = ", ".join(f"{name} {type_}" for name, type_ in JOB_RUN_AUDIT_COLUMNS)

_SUCCESS = frozenset({"SUCCEEDED", "SKIPPED"})
_NO_END = "NO_END_EVENT"
_TOTALS = {
    "rows_written_total": "rows_written",
    "rows_inserted_total": "rows_inserted",
    "rows_updated_total": "rows_updated",
    "rows_deleted_total": "rows_deleted",
}
_MAX_ERROR_CHARS_IN_MESSAGE = 300


class JobRunFailed(Exception):
    """Raised by finalize_audit so a FAILED or PARTIAL job run shows as failed in Databricks."""


def latest_attempts(task_runs: Iterable[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    """Keep the most recent attempt of each task (repair runs add new attempts), excluding finalize_audit itself."""
    latest: dict[str, Mapping[str, Any]] = {}
    for run in task_runs:
        key = run.get("task_key") or run.get("task_run_id")
        if key == FINALIZE_TASK_KEY:
            continue
        current = latest.get(key)
        if current is None or _sort_key(run.get("started_at")) >= _sort_key(current.get("started_at")):
            latest[key] = run
    return sorted(latest.values(), key=lambda r: (_sort_key(r.get("started_at")), str(r.get("task_key"))))


def summarize_job_run(
    task_runs: Iterable[Mapping[str, Any]],
    context: RunContext,
    *,
    trigger_type: str | None = None,
    now: dt.datetime | None = None,
) -> dict[str, Any]:
    """Build the job_run_audit row for one job run from its v_task_runs rows."""
    latest = latest_attempts(task_runs)
    succeeded = sum(1 for r in latest if r.get("status") in _SUCCESS)
    no_end = sum(1 for r in latest if r.get("status") == _NO_END)
    starts = [r["started_at"] for r in latest if r.get("started_at") is not None]
    ends = [r["ended_at"] for r in latest if r.get("ended_at") is not None]
    started_at = min(starts) if starts else None
    ended_at = max(ends) if ends else None

    if not latest:
        status = "FAILED"
    elif succeeded == len(latest):
        status = "SUCCEEDED"
    else:
        status = "PARTIAL" if succeeded else "FAILED"

    return {
        "audit_id": str(uuid.uuid4()),
        "job_id": context.job_id,
        "job_run_id": context.job_run_id,
        "job_name": context.job_name,
        "environment": context.environment,
        "code_version": context.code_version,
        "trigger_type": trigger_type,
        "started_at": started_at,
        "ended_at": ended_at,
        "duration_seconds": int((ended_at - started_at).total_seconds()) if started_at and ended_at else None,
        "status": status,
        "tasks_total": len(latest),
        "tasks_succeeded": succeeded,
        "tasks_failed": len(latest) - succeeded - no_end,
        "tasks_no_end": no_end,
        **{total: _sum_or_none(r.get(column) for r in latest) for total, column in _TOTALS.items()},
        "finalized_at": now or dt.datetime.now(dt.UTC),
    }


def failure_message(summary: Mapping[str, Any], task_runs: Iterable[Mapping[str, Any]]) -> str:
    """Human-readable reason, shown in the Jobs UI and failure e-mails."""
    head = f"Job run {summary.get('job_run_id')} ({summary.get('job_name')}) is {summary['status']}"
    if not summary["tasks_total"]:
        return f"{head}: no audited task runs found. Do the tasks use audit_run() and pass job_run_id?"
    counts = (
        f"{summary['tasks_failed']} failed, {summary['tasks_no_end']} without END, "
        f"{summary['tasks_succeeded']} of {summary['tasks_total']} succeeded"
    )
    lines = [f"{head}: {counts}."]
    for run in latest_attempts(task_runs):
        status = run.get("status")
        if status in _SUCCESS:
            continue
        if status == _NO_END:
            lines.append(f"  - {run.get('task_key')}: {_NO_END} (started but never finished: crash, timeout or cancel)")
        else:
            error = str(run.get("error_message") or "")[:_MAX_ERROR_CHARS_IN_MESSAGE]
            lines.append(f"  - {run.get('task_key')}: {status} {run.get('error_class') or ''}: {error}".rstrip(": "))
    return "\n".join(lines)


def check_job_run(summary: Mapping[str, Any], task_runs: Iterable[Mapping[str, Any]]) -> None:
    """Raise JobRunFailed unless the job run SUCCEEDED."""
    if summary["status"] != "SUCCEEDED":
        raise JobRunFailed(failure_message(summary, task_runs))


# --- Spark I/O -----------------------------------------------------------------------------------------------------


def read_task_runs(spark: Any, catalog: str, ops_schema: str, job_run_id: str) -> list[dict[str, Any]]:
    """All v_task_runs rows of one job run (every attempt; latest_attempts() picks the current ones)."""
    view = _quote_name(f"{catalog}.{ops_schema}.v_task_runs")
    df = spark.sql(f"SELECT * FROM {view} WHERE job_run_id = :job_run_id", args={"job_run_id": job_run_id})
    return [row.asDict() for row in df.collect()]


def spark_job_run_writer(spark: Any, catalog: str, ops_schema: str):
    """Return a writer that appends one row to ``<catalog>.<ops_schema>.job_run_audit``."""
    table = _quote_name(f"{catalog}.{ops_schema}.job_run_audit")
    names = [name for name, _ in JOB_RUN_AUDIT_COLUMNS]

    def write(row: Mapping[str, Any]) -> None:
        df = spark.createDataFrame([tuple(row[name] for name in names)], schema=JOB_RUN_AUDIT_DDL)
        df.write.mode("append").saveAsTable(table)

    return write


# --- internals ---------------------------------------------------------------------------------------------------


def _sort_key(value: Any) -> tuple[bool, Any]:
    """Sort None before any timestamp without comparing None to datetime."""
    return (value is not None, value if value is not None else 0)


def _sum_or_none(values: Iterable[Any]) -> int | None:
    """Sum of reported values; None if no task reported this counter (NULL = not measured, not zero)."""
    reported = [int(v) for v in values if v is not None]
    return sum(reported) if reported else None
