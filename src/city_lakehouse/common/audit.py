"""Run-level audit logging for Databricks jobs.

Every task wraps its work in ``audit_run``. The helper appends a START event to
``<catalog>.<ops_schema>.task_run_audit`` on entry and an END event on exit, so the ``v_task_runs`` view shows one
row per task run with its status, counters and watermarks::

    with audit_run(spark, dbutils, pipeline_layer="landing", source_name="chicago_311", target_object=path) as run:
        run.set(load_mode="incremental", window_start=start, watermark_before=wm)  # overwrite a value
        run.add(api_calls=1, files_written=1)                                     # add to a counter
        if nothing_new:
            run.skip("No new records")                                            # end as SKIPPED, leave the block
        with run.delta_metrics("workspace.bronze.chicago_311"):                   # rows inserted/updated/deleted
            df.write.mode("append").saveAsTable("workspace.bronze.chicago_311")

Rules:

- Run context (job ids, environment, code version, ...) comes from the job's standard parameters, which Databricks
  exposes to notebooks as widgets. Without a job run id the run counts as ``interactive`` and gets a generated
  ``task_run_id`` so START and END still pair up.
- An exception inside the block is recorded as FAILED, then re-raised so the task still fails.
- Writing an audit row never breaks the pipeline: if the write fails, the helper only prints a warning.
"""

from __future__ import annotations

import datetime as dt
import json
import sys
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, NoReturn

__all__ = [
    "AuditRun",
    "RunContext",
    "SkipRun",
    "audit_run",
    "read_run_context",
    "spark_event_writer",
    "sum_delta_metrics",
]

# Columns of task_run_audit in table order, minus the generated column event_date (Delta computes it on write).
# tests/test_audit.py checks this list against src/ops/create_audit_tables.sql so the two cannot drift apart.
TASK_RUN_AUDIT_COLUMNS: tuple[tuple[str, str], ...] = (
    ("event_id", "string"),
    ("event_type", "string"),
    ("event_ts", "timestamp"),
    ("job_id", "string"),
    ("job_run_id", "string"),
    ("task_run_id", "string"),
    ("job_name", "string"),
    ("task_key", "string"),
    ("attempt_number", "int"),
    ("environment", "string"),
    ("code_version", "string"),
    ("pipeline_layer", "string"),
    ("source_name", "string"),
    ("target_object", "string"),
    ("status", "string"),
    ("error_class", "string"),
    ("error_message", "string"),
    ("load_mode", "string"),
    ("window_start", "string"),
    ("window_end", "string"),
    ("watermark_before", "string"),
    ("watermark_after", "string"),
    ("rows_read", "bigint"),
    ("rows_written", "bigint"),
    ("rows_inserted", "bigint"),
    ("rows_updated", "bigint"),
    ("rows_deleted", "bigint"),
    ("rows_rejected", "bigint"),
    ("files_written", "bigint"),
    ("bytes_written", "bigint"),
    ("api_calls", "bigint"),
    ("api_retries", "bigint"),
    ("parameters", "string"),
    ("metrics", "string"),
)
# Explicit schema for the one-row DataFrame: Spark cannot infer a type for columns that are None.
TASK_RUN_AUDIT_DDL = ", ".join(f"{name} {type_}" for name, type_ in TASK_RUN_AUDIT_COLUMNS)

# Job parameters every job passes (see CLAUDE.md). task_run_id and task_key are set per task.
STANDARD_PARAMETERS = (
    "catalog",
    "ops_schema",
    "job_id",
    "job_run_id",
    "task_run_id",
    "job_name",
    "task_key",
    "environment",
    "code_version",
    "attempt_number",
)
PIPELINE_LAYERS = frozenset({"landing", "bronze", "silver", "gold", "ops"})
LOAD_MODES = frozenset({"backfill", "incremental", "full_refresh"})
SETTABLE_FIELDS = frozenset(
    {"target_object", "load_mode", "window_start", "window_end", "watermark_before", "watermark_after", "metrics"}
)
COUNTER_FIELDS = (
    "rows_read",
    "rows_written",
    "rows_inserted",
    "rows_updated",
    "rows_deleted",
    "rows_rejected",
    "files_written",
    "bytes_written",
    "api_calls",
    "api_retries",
)
MAX_ERROR_MESSAGE_CHARS = 4000

# Delta history operations that only append/insert rows (their numOutputRows = rows inserted).
_INSERT_OPERATIONS = frozenset(
    {
        "WRITE",
        "STREAMING UPDATE",
        "CREATE TABLE AS SELECT",
        "REPLACE TABLE AS SELECT",
        "CREATE OR REPLACE TABLE AS SELECT",
    }
)
# Exceptions that mean "stopped on purpose", not "failed". Verify the notebook-exit class name in a real job run.
_CLEAN_EXIT_NAMES = frozenset({"NotebookExit", "_StopExecution", "StopExecution"})

EventWriter = Callable[[dict[str, Any]], None]


class SkipRun(BaseException):
    """Raised by ``AuditRun.skip``; ``audit_run`` catches it and records the run as SKIPPED.

    It subclasses BaseException (like KeyboardInterrupt) so an ``except Exception`` inside the block can't swallow it.
    """

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class RunContext:
    """Who/what/where of a task run, read once from the job parameters."""

    catalog: str | None
    ops_schema: str | None
    job_id: str | None
    job_run_id: str | None
    task_run_id: str
    job_name: str | None
    task_key: str | None
    environment: str
    code_version: str | None
    attempt_number: int | None
    parameters: dict[str, str] = field(default_factory=dict)

    @property
    def is_interactive(self) -> bool:
        return self.job_run_id is None


def read_run_context(dbutils: Any, *, catalog: str | None = None, ops_schema: str | None = None) -> RunContext:
    """Build the run context from widgets. ``catalog``/``ops_schema`` arguments override the widget values."""
    raw = _widget_values(dbutils)
    p = {name: _resolved(raw.get(name)) for name in STANDARD_PARAMETERS}
    interactive = p["job_run_id"] is None
    attempt = p["attempt_number"]
    return RunContext(
        catalog=catalog or p["catalog"],
        ops_schema=ops_schema or p["ops_schema"],
        job_id=p["job_id"],
        job_run_id=p["job_run_id"],
        task_run_id=p["task_run_id"] or f"{'interactive' if interactive else 'generated'}-{uuid.uuid4()}",
        job_name=p["job_name"],
        task_key=p["task_key"],
        environment="interactive" if interactive else (p["environment"] or "unknown"),
        code_version=p["code_version"],
        attempt_number=int(attempt) if attempt and attempt.isdigit() else None,
        parameters=raw,
    )


class AuditRun:
    """Collects values and counters for one task run and writes its START/END events. Create it via ``audit_run``."""

    def __init__(
        self,
        context: RunContext,
        *,
        pipeline_layer: str,
        source_name: str | None,
        target_object: str | None,
        write_event: EventWriter,
        spark: Any = None,
    ):
        if pipeline_layer not in PIPELINE_LAYERS:
            raise ValueError(f"pipeline_layer must be one of {sorted(PIPELINE_LAYERS)}, got {pipeline_layer!r}")
        self.context = context
        self.pipeline_layer = pipeline_layer
        self.source_name = source_name
        self._spark = spark
        self._write_event = write_event
        self._values: dict[str, Any] = {"target_object": target_object}
        self._counters: dict[str, int] = {}
        self._metrics: dict[str, Any] = {}

    # --- public API used inside the `with` block ------------------------------------------------------------------

    def set(self, **values: Any) -> None:
        """Overwrite values, e.g. ``set(load_mode="incremental", watermark_after=ts)``.

        ``metrics`` takes a dict and is merged into the run's free-form metrics instead of replacing them.
        """
        unknown = set(values) - SETTABLE_FIELDS
        if unknown:
            raise ValueError(f"Unknown audit field(s) for set(): {sorted(unknown)}; allowed: {sorted(SETTABLE_FIELDS)}")
        load_mode = values.get("load_mode")
        if load_mode is not None and load_mode not in LOAD_MODES:
            raise ValueError(f"load_mode must be one of {sorted(LOAD_MODES)}, got {load_mode!r}")
        if "metrics" in values:
            metrics = values.pop("metrics")
            if not isinstance(metrics, Mapping):
                raise TypeError("metrics must be a dict")
            self._metrics.update(metrics)
        self._values.update(values)

    def add(self, **counts: int) -> None:
        """Add to counters, e.g. ``add(api_calls=1, rows_read=500)``. Counters never touched stay NULL."""
        unknown = set(counts) - set(COUNTER_FIELDS)
        if unknown:
            raise ValueError(f"Unknown audit counter(s) for add(): {sorted(unknown)}; allowed: {list(COUNTER_FIELDS)}")
        for name, n in counts.items():
            if isinstance(n, bool) or not isinstance(n, int):
                raise TypeError(f"{name} must be an int, got {type(n).__name__}")
            self._counters[name] = self._counters.get(name, 0) + n

    def skip(self, reason: str) -> NoReturn:
        """End the run as SKIPPED and leave the ``with`` block immediately (nothing after this line runs)."""
        raise SkipRun(reason)

    @contextmanager
    def delta_metrics(self, table: str) -> Iterator[None]:
        """Count rows written to a Delta table by the code inside this block.

        Records the table's version on entry; on exit, adds up the operation metrics of every newer commit from
        ``DESCRIBE HISTORY`` into rows_inserted/updated/deleted and rows_written (= inserted + updated). Don't also
        ``add(rows_written=...)`` for the same write. Assumes nothing else writes to the table meanwhile (true here:
        one writer job per table). Metrics are captured even if the block fails, since some commits may have landed.
        """
        start_version: int | None
        try:
            start_version = _latest_version(self._spark, table)
        except Exception as exc:  # noqa: BLE001 - auditing must never break the pipeline
            _warn(f"could not read Delta version of {table}; its row counts won't be captured ({_brief(exc)})")
            start_version = None
        try:
            yield
        finally:
            if start_version is not None:
                try:
                    self.add(**sum_delta_metrics(_history_since(self._spark, table, start_version)))
                except Exception as exc:  # noqa: BLE001
                    _warn(f"could not read Delta history of {table} ({_brief(exc)})")

    @property
    def counters(self) -> dict[str, int]:
        return dict(self._counters)

    # --- event writing ----------------------------------------------------------------------------------------------

    def _emit(self, event_type: str, status: str, error: BaseException | None = None) -> None:
        try:
            self._write_event(self._event(event_type, status, error))
        except Exception as exc:  # noqa: BLE001 - a failed audit write only warns
            _warn(f"could not write {event_type} event for task_run_id={self.context.task_run_id} ({_brief(exc)})")

    def _event(self, event_type: str, status: str, error: BaseException | None = None) -> dict[str, Any]:
        ctx = self.context
        is_end = event_type == "END"
        error_class, error_message = _describe_error(error) if error is not None else (None, None)
        return {
            "event_id": str(uuid.uuid4()),
            "event_type": event_type,
            "event_ts": dt.datetime.now(dt.UTC),
            "job_id": ctx.job_id,
            "job_run_id": ctx.job_run_id,
            "task_run_id": ctx.task_run_id,
            "job_name": ctx.job_name,
            "task_key": ctx.task_key,
            "attempt_number": ctx.attempt_number,
            "environment": ctx.environment,
            "code_version": ctx.code_version,
            "pipeline_layer": self.pipeline_layer,
            "source_name": self.source_name,
            "target_object": self._values.get("target_object"),
            "status": status,
            "error_class": error_class,
            "error_message": error_message,
            "load_mode": self._values.get("load_mode"),
            "window_start": _as_text(self._values.get("window_start")),
            "window_end": _as_text(self._values.get("window_end")),
            "watermark_before": _as_text(self._values.get("watermark_before")),
            "watermark_after": _as_text(self._values.get("watermark_after")),
            **{name: self._counters.get(name) if is_end else None for name in COUNTER_FIELDS},
            "parameters": json.dumps(ctx.parameters, sort_keys=True, default=str),
            "metrics": json.dumps(self._metrics, sort_keys=True, default=str) if is_end and self._metrics else None,
        }


@contextmanager
def audit_run(
    spark: Any,
    dbutils: Any,
    *,
    pipeline_layer: str,
    source_name: str | None = None,
    target_object: str | None = None,
    catalog: str | None = None,
    ops_schema: str | None = None,
    write_event: EventWriter | None = None,
) -> Iterator[AuditRun]:
    """Audit one task run: START on enter, END (SUCCEEDED / FAILED / SKIPPED) on exit. See the module docstring.

    ``write_event`` replaces the Spark writer (tests pass ``list.append``).
    """
    context = read_run_context(dbutils, catalog=catalog, ops_schema=ops_schema)
    if write_event is None:
        if spark is not None and context.catalog and context.ops_schema:
            write_event = spark_event_writer(spark, context.catalog, context.ops_schema)
        else:
            _warn("catalog/ops_schema unknown (set the widgets or pass them); audit events will NOT be written")
            write_event = _discard_event

    run = AuditRun(
        context,
        pipeline_layer=pipeline_layer,
        source_name=source_name,
        target_object=target_object,
        write_event=write_event,
        spark=spark,
    )
    run._emit("START", "RUNNING")
    try:
        yield run
    except SkipRun as skip:
        run.set(metrics={"skip_reason": skip.reason})
        run._emit("END", "SKIPPED")  # returning normally tells contextmanager to swallow the SkipRun
    except BaseException as exc:
        run._emit("END", "SUCCEEDED" if _is_clean_exit(exc) else "FAILED", error=None if _is_clean_exit(exc) else exc)
        raise
    else:
        run._emit("END", "SUCCEEDED")


def spark_event_writer(spark: Any, catalog: str, ops_schema: str) -> EventWriter:
    """Return a writer that appends one event row to ``<catalog>.<ops_schema>.task_run_audit``."""
    table = _quote_name(f"{catalog}.{ops_schema}.task_run_audit")
    names = [name for name, _ in TASK_RUN_AUDIT_COLUMNS]

    def write(row: dict[str, Any]) -> None:
        df = spark.createDataFrame([tuple(row[name] for name in names)], schema=TASK_RUN_AUDIT_DDL)
        df.write.mode("append").saveAsTable(table)

    return write


def sum_delta_metrics(history: Iterable[Mapping[str, Any]]) -> dict[str, int]:
    """Add up row counts from ``DESCRIBE HISTORY`` rows (dicts with ``operation`` and ``operationMetrics``).

    MERGE uses numTargetRows{Inserted,Updated,Deleted}; DELETE/UPDATE use numDeletedRows/numUpdatedRows; appends and
    CTAS use numOutputRows. Maintenance commits (OPTIMIZE, VACUUM, ...) are ignored. An overwrite counts its new rows as
    inserted; the rows it replaced are not counted as deleted (Delta doesn't report them).
    """
    inserted = updated = deleted = 0
    for commit in history:
        operation = str(commit.get("operation") or "").upper()
        metrics = {k: int(v) for k, v in (commit.get("operationMetrics") or {}).items() if _is_int(v)}
        if operation == "MERGE" or "numTargetRowsInserted" in metrics:
            inserted += metrics.get("numTargetRowsInserted", 0)
            updated += metrics.get("numTargetRowsUpdated", 0)
            deleted += metrics.get("numTargetRowsDeleted", 0)
        elif operation == "DELETE":
            deleted += metrics.get("numDeletedRows", 0)
        elif operation == "UPDATE":
            updated += metrics.get("numUpdatedRows", 0)
        elif operation in _INSERT_OPERATIONS:
            inserted += metrics.get("numOutputRows", 0)
    return {
        "rows_written": inserted + updated,
        "rows_inserted": inserted,
        "rows_updated": updated,
        "rows_deleted": deleted,
    }


# --- internals ---------------------------------------------------------------------------------------------------------


def _widget_values(dbutils: Any) -> dict[str, str]:
    """All widget values; falls back to reading the standard names one by one if getAll() isn't available."""
    if dbutils is None:
        return {}
    values: dict[str, str] = {}
    try:
        values.update(dbutils.widgets.getAll())
    except Exception:  # noqa: BLE001, S110 - older runtimes / no widgets
        pass
    for name in STANDARD_PARAMETERS:
        if name not in values:
            try:
                values[name] = dbutils.widgets.get(name)
            except Exception:  # noqa: BLE001, S112 - widget not defined in this notebook
                continue
    return values


def _resolved(value: Any) -> str | None:
    """Empty strings and unresolved ``{{job.run_id}}``-style placeholders count as missing."""
    if value is None:
        return None
    text = str(value).strip()
    return None if not text or text.startswith("{{") else text


def _latest_version(spark: Any, table: str) -> int:
    """Current Delta version of ``table``; -1 if it doesn't exist yet (the block will create it)."""
    if not spark.catalog.tableExists(table):
        return -1
    row = spark.sql(f"DESCRIBE HISTORY {_quote_name(table)} LIMIT 1").select("version").first()
    return int(row["version"]) if row is not None else -1


def _history_since(spark: Any, table: str, version: int) -> list[dict[str, Any]]:
    df = spark.sql(f"DESCRIBE HISTORY {_quote_name(table)}").where(f"version > {int(version)}")
    return [row.asDict() for row in df.select("version", "operation", "operationMetrics").collect()]


def _quote_name(name: str) -> str:
    """Back-quote each part of a dotted name so it can't inject SQL: a.b.c -> `a`.`b`.`c`."""
    return ".".join(f"`{part.strip('`').replace('`', '``')}`" for part in name.split("."))


def _describe_error(exc: BaseException) -> tuple[str, str]:
    """Exception class (plus Spark error condition when there is one) and a truncated message."""
    condition = None
    for getter in ("getCondition", "getErrorClass"):  # PySpark exceptions expose the error condition
        method = getattr(exc, getter, None)
        if callable(method):
            try:
                condition = method()
            except Exception:  # noqa: BLE001
                condition = None
            if condition:
                break
    error_class = f"{type(exc).__name__}[{condition}]" if condition else type(exc).__name__
    message = str(exc) or repr(exc)
    return error_class, message[:MAX_ERROR_MESSAGE_CHARS]


def _is_clean_exit(exc: BaseException) -> bool:
    if isinstance(exc, SystemExit):
        return exc.code in (None, 0)
    return type(exc).__name__ in _CLEAN_EXIT_NAMES


def _as_text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, dt.date | dt.datetime):
        return value.isoformat()
    return str(value)


def _is_int(value: Any) -> bool:
    return str(value).lstrip("-").isdigit()


def _brief(exc: BaseException) -> str:
    return f"{type(exc).__name__}: {str(exc)[:300]}"


def _warn(message: str) -> None:
    print(f"[audit] WARNING: {message}", file=sys.stderr)


def _discard_event(row: dict[str, Any]) -> None:
    return None
