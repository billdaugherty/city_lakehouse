"""Unit tests for city_lakehouse.common.audit. No Spark and no network: events are collected in a list."""

import datetime as dt
import json
import re
from pathlib import Path

import pytest

from city_lakehouse.common import audit
from city_lakehouse.common.audit import AuditRun, audit_run, read_run_context, sum_delta_metrics

COLUMN_NAMES = [name for name, _ in audit.TASK_RUN_AUDIT_COLUMNS]

JOB_PARAMS = {
    "catalog": "workspace",
    "ops_schema": "ops",
    "bronze_schema": "bronze",
    "job_id": "111",
    "job_run_id": "222",
    "task_run_id": "333",
    "job_name": "ingest_chicago_311",
    "task_key": "land_raw",
    "environment": "dev",
    "code_version": "abc123",
}


class FakeWidgets:
    def __init__(self, values):
        self._values = dict(values)

    def getAll(self):
        return dict(self._values)

    def get(self, name):
        if name not in self._values:
            raise ValueError(f"No input widget named {name} is defined")
        return self._values[name]


class FakeDbutils:
    def __init__(self, values):
        self.widgets = FakeWidgets(values)


def audited(events, params=JOB_PARAMS, **kwargs):
    kwargs.setdefault("pipeline_layer", "landing")
    return audit_run(None, FakeDbutils(params), write_event=events.append, **kwargs)


# --- lifecycle ---------------------------------------------------------------------------------------------------------


def test_success_writes_start_and_end_with_values():
    events = []
    with audited(events, source_name="chicago_311", target_object="/Volumes/x") as run:
        run.set(load_mode="incremental", watermark_before=dt.datetime(2026, 12, 1, 8, 30))
        run.add(api_calls=2, rows_written=10)
        run.add(api_calls=1)

    start, end = events
    assert (start["event_type"], start["status"]) == ("START", "RUNNING")
    assert (end["event_type"], end["status"]) == ("END", "SUCCEEDED")
    assert start["task_run_id"] == end["task_run_id"] == "333"
    assert start["api_calls"] is None  # counters are only reported on END
    assert end["api_calls"] == 3 and end["rows_written"] == 10
    assert end["rows_read"] is None  # never touched -> NULL, not 0
    assert end["load_mode"] == "incremental"
    assert end["watermark_before"] == "2026-12-01T08:30:00"
    assert end["source_name"] == "chicago_311" and end["target_object"] == "/Volumes/x"
    assert end["environment"] == "dev" and end["code_version"] == "abc123"
    assert start["event_id"] != end["event_id"]
    assert end["event_ts"].tzinfo is not None


def test_exception_writes_failed_and_reraises():
    events = []
    with pytest.raises(RuntimeError, match="boom"), audited(events):
        raise RuntimeError("boom")

    end = events[-1]
    assert end["status"] == "FAILED"
    assert end["error_class"] == "RuntimeError"
    assert end["error_message"] == "boom"


def test_error_message_is_truncated():
    events = []
    with pytest.raises(ValueError), audited(events):
        raise ValueError("x" * 10_000)
    assert len(events[-1]["error_message"]) == audit.MAX_ERROR_MESSAGE_CHARS


def test_spark_error_condition_is_recorded():
    class AnalysisException(Exception):
        def getCondition(self):
            return "TABLE_OR_VIEW_NOT_FOUND"

    events = []
    with pytest.raises(AnalysisException), audited(events):
        raise AnalysisException("table not found")
    assert events[-1]["error_class"] == "AnalysisException[TABLE_OR_VIEW_NOT_FOUND]"


def test_skip_ends_as_skipped_and_leaves_block():
    events = []
    reached = []
    with audited(events) as run:
        try:
            run.skip("No new records")
        except Exception:  # noqa: BLE001 - deliberate: SkipRun is a BaseException, so this must not catch it
            reached.append("swallowed")
        reached.append("after skip")

    assert reached == []
    end = events[-1]
    assert end["status"] == "SKIPPED"
    assert json.loads(end["metrics"]) == {"skip_reason": "No new records"}


def test_clean_system_exit_counts_as_success():
    events = []
    with pytest.raises(SystemExit), audited(events):
        raise SystemExit(0)
    assert events[-1]["status"] == "SUCCEEDED"
    assert events[-1]["error_class"] is None


def test_failed_audit_write_only_warns(capsys):
    def broken_writer(row):
        raise OSError("warehouse down")

    ran = []
    with audit_run(None, FakeDbutils(JOB_PARAMS), pipeline_layer="bronze", write_event=broken_writer):
        ran.append(True)

    assert ran == [True]
    err = capsys.readouterr().err
    assert "could not write START event" in err and "could not write END event" in err


def test_missing_catalog_disables_writes_with_warning(capsys):
    params = {k: v for k, v in JOB_PARAMS.items() if k != "catalog"}
    with audit_run(object(), FakeDbutils(params), pipeline_layer="landing"):
        pass
    assert "audit events will NOT be written" in capsys.readouterr().err


# --- run context -------------------------------------------------------------------------------------------------------


def test_interactive_run_without_widgets():
    events = []
    with audit_run(
        None, None, pipeline_layer="landing", catalog="workspace", ops_schema="ops", write_event=events.append
    ):
        pass

    start, end = events
    assert start["environment"] == "interactive"
    assert start["job_id"] is None and start["job_run_id"] is None
    assert start["task_run_id"].startswith("interactive-")
    assert start["task_run_id"] == end["task_run_id"]


def test_unresolved_placeholders_count_as_missing():
    params = {**JOB_PARAMS, "job_run_id": "{{job.run_id}}", "task_run_id": "", "attempt_number": "{{x}}"}
    ctx = read_run_context(FakeDbutils(params))
    assert ctx.is_interactive
    assert ctx.environment == "interactive"
    assert ctx.task_run_id.startswith("interactive-")
    assert ctx.attempt_number is None


def test_arguments_override_widgets_and_attempt_is_parsed():
    ctx = read_run_context(FakeDbutils({**JOB_PARAMS, "attempt_number": "2"}), catalog="other", ops_schema="ops2")
    assert (ctx.catalog, ctx.ops_schema, ctx.attempt_number) == ("other", "ops2", 2)


def test_all_widget_values_are_captured_as_json():
    events = []
    with audited(events):
        pass
    assert json.loads(events[0]["parameters"]) == JOB_PARAMS


def test_widgets_fall_back_to_get_when_get_all_missing():
    class OldWidgets(FakeWidgets):
        def getAll(self):
            raise AttributeError("getAll")

    dbutils = FakeDbutils({})
    dbutils.widgets = OldWidgets(JOB_PARAMS)
    ctx = read_run_context(dbutils)
    assert ctx.job_run_id == "222" and ctx.catalog == "workspace"
    assert "bronze_schema" not in ctx.parameters  # only standard names can be discovered without getAll


# --- set / add validation ----------------------------------------------------------------------------------------------


def make_run(events=None):
    ctx = read_run_context(FakeDbutils(JOB_PARAMS))
    return AuditRun(
        ctx,
        pipeline_layer="silver",
        source_name="s",
        target_object="t",
        write_event=(events if events is not None else []).append,
    )


def test_set_rejects_unknown_field():
    with pytest.raises(ValueError, match="rows_writen"):
        make_run().set(rows_writen=1)


def test_set_rejects_bad_load_mode():
    with pytest.raises(ValueError, match="load_mode"):
        make_run().set(load_mode="sometimes")


def test_set_metrics_merges():
    events = []
    run = make_run(events)
    run.set(metrics={"a": 1})
    run.set(metrics={"b": 2})
    run._emit("END", "SUCCEEDED")
    assert json.loads(events[-1]["metrics"]) == {"a": 1, "b": 2}


def test_add_rejects_unknown_counter_and_non_int():
    run = make_run()
    with pytest.raises(ValueError, match="rows_writen"):
        run.add(rows_writen=1)
    with pytest.raises(TypeError):
        run.add(rows_read=1.5)
    with pytest.raises(TypeError):
        run.add(rows_read=True)


def test_invalid_pipeline_layer():
    with pytest.raises(ValueError, match="pipeline_layer"), audited([], pipeline_layer="platinum"):
        pass


# --- Delta metrics -----------------------------------------------------------------------------------------------------


def test_sum_delta_metrics_by_operation():
    history = [
        {"operation": "WRITE", "operationMetrics": {"numOutputRows": "100"}},
        {"operation": "STREAMING UPDATE", "operationMetrics": {"numOutputRows": "5"}},
        {
            "operation": "MERGE",
            "operationMetrics": {
                "numTargetRowsInserted": "3",
                "numTargetRowsUpdated": "7",
                "numTargetRowsDeleted": "1",
                "numOutputRows": "999",  # includes copied, unchanged rows: must be ignored for MERGE
            },
        },
        {"operation": "DELETE", "operationMetrics": {"numDeletedRows": "2"}},
        {"operation": "UPDATE", "operationMetrics": {"numUpdatedRows": "4"}},
        {"operation": "OPTIMIZE", "operationMetrics": {"numOutputRows": "12345"}},
        {"operation": "WRITE", "operationMetrics": None},
    ]
    assert sum_delta_metrics(history) == {
        "rows_written": 105 + 3 + 7 + 4,
        "rows_inserted": 108,
        "rows_updated": 11,
        "rows_deleted": 3,
    }


def test_delta_metrics_block_adds_counts(monkeypatch):
    calls = {}
    monkeypatch.setattr(audit, "_latest_version", lambda spark, table: 4)

    def fake_history(spark, table, version):
        calls["since"] = version
        return [{"operation": "MERGE", "operationMetrics": {"numTargetRowsInserted": "2", "numTargetRowsUpdated": "1"}}]

    monkeypatch.setattr(audit, "_history_since", fake_history)
    run = make_run()
    with run.delta_metrics("workspace.silver.x"):
        pass
    assert calls["since"] == 4
    assert run.counters == {"rows_written": 3, "rows_inserted": 2, "rows_updated": 1, "rows_deleted": 0}


def test_delta_metrics_captures_even_when_block_fails(monkeypatch):
    monkeypatch.setattr(audit, "_latest_version", lambda spark, table: -1)
    monkeypatch.setattr(
        audit, "_history_since", lambda s, t, v: [{"operation": "WRITE", "operationMetrics": {"numOutputRows": "8"}}]
    )
    run = make_run()
    with pytest.raises(RuntimeError), run.delta_metrics("t"):
        raise RuntimeError("second write failed")
    assert run.counters["rows_inserted"] == 8


def test_delta_metrics_errors_only_warn(monkeypatch, capsys):
    def broken(*args):
        raise RuntimeError("no access")

    monkeypatch.setattr(audit, "_latest_version", broken)
    run = make_run()
    ran = []
    with run.delta_metrics("t"):
        ran.append(True)
    assert ran == [True]
    assert run.counters == {}
    assert "could not read Delta version" in capsys.readouterr().err


# --- Spark writer and schema -------------------------------------------------------------------------------------------


def test_event_has_exactly_the_table_columns_in_order():
    events = []
    with audited(events):
        pass
    assert list(events[0]) == COLUMN_NAMES


def test_columns_match_create_audit_tables_sql():
    sql = (Path(__file__).parents[1] / "src" / "ops" / "create_audit_tables.sql").read_text()
    body = re.search(r"CREATE TABLE IF NOT EXISTS task_run_audit \((.*?)\n\)", sql, re.DOTALL).group(1)
    ddl_columns = [(n, t.lower()) for n, t in re.findall(r"^\s+(\w+)\s+(\w+)", body, re.MULTILINE) if n != "event_date"]
    assert list(audit.TASK_RUN_AUDIT_COLUMNS) == ddl_columns


def test_spark_event_writer_appends_one_row_in_column_order():
    class FakeWriter:
        def __init__(self, sink):
            self.sink = sink

        def mode(self, mode):
            self.sink["mode"] = mode
            return self

        def saveAsTable(self, name):
            self.sink["table"] = name

    class FakeDataFrame:
        def __init__(self, sink):
            self.write = FakeWriter(sink)

    class FakeSpark:
        def __init__(self):
            self.sink = {}

        def createDataFrame(self, data, schema):
            self.sink["data"], self.sink["schema"] = data, schema
            return FakeDataFrame(self.sink)

    spark = FakeSpark()
    row = {name: f"v_{name}" for name in COLUMN_NAMES}
    audit.spark_event_writer(spark, "workspace", "ops")(row)

    assert spark.sink["table"] == "`workspace`.`ops`.`task_run_audit`"
    assert spark.sink["mode"] == "append"
    assert spark.sink["data"] == [tuple(f"v_{name}" for name in COLUMN_NAMES)]
    assert spark.sink["schema"] == audit.TASK_RUN_AUDIT_DDL


def test_quote_name_escapes_backticks():
    assert audit._quote_name("a.b`c.d") == "`a`.`b``c`.`d`"
