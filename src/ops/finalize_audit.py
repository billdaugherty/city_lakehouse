# Databricks notebook source
# MAGIC %md
# MAGIC # finalize_audit
# MAGIC
# MAGIC The **last task of every job**. It runs with `run_if: ALL_DONE`, so it runs even when an upstream task failed.
# MAGIC
# MAGIC 1. Reads every task run of this job run from `ops.v_task_runs`.
# MAGIC 2. Summarises them (latest attempt per task, so a successful repair counts as fixed) into one `ops.job_run_audit` row.
# MAGIC 3. **Raises if the job run is FAILED or PARTIAL.** Databricks judges a job run by its leaf tasks, and this task is
# MAGIC    the leaf, so raising is what makes the run show red and trigger failure alerts.
# MAGIC
# MAGIC Logic lives in `city_lakehouse.common.finalize` (unit-tested); this notebook only wires it together.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Import the shared package
# MAGIC The bundle deploys `src/` to the workspace, and a notebook's working directory is its own folder (`src/ops`).
# MAGIC Adding the parent folder to `sys.path` makes `city_lakehouse` importable without building a wheel.

# COMMAND ----------

import os
import sys

_src = os.path.abspath(os.path.join(os.getcwd(), ".."))
if _src not in sys.path:
    sys.path.insert(0, _src)

from city_lakehouse.common.audit import read_run_context
from city_lakehouse.common.finalize import (
    check_job_run,
    read_task_runs,
    spark_job_run_writer,
    summarize_job_run,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Read the run context
# MAGIC Job parameters arrive as widgets. Without a `job_run_id` there is no job run to finalize (interactive use).

# COMMAND ----------

ctx = read_run_context(dbutils)
if ctx.is_interactive:
    dbutils.notebook.exit("No job_run_id: nothing to finalize (interactive run).")
if not (ctx.catalog and ctx.ops_schema):
    raise ValueError("finalize_audit needs the catalog and ops_schema job parameters.")

trigger_type = ctx.parameters.get("trigger_type")
print(f"Finalizing job run {ctx.job_run_id} ({ctx.job_name}) in {ctx.catalog}.{ctx.ops_schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Summarise the task runs
# MAGIC If the view can't be read we let the error propagate: without it we can't vouch for the run, so red is honest.

# COMMAND ----------

task_runs = read_task_runs(spark, ctx.catalog, ctx.ops_schema, ctx.job_run_id)
summary = summarize_job_run(task_runs, ctx, trigger_type=trigger_type)

for name in ("status", "tasks_total", "tasks_succeeded", "tasks_failed", "tasks_no_end", "rows_written_total"):
    print(f"{name:>20}: {summary[name]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Append the `job_run_audit` row
# MAGIC A failed write only warns: the data tasks are already done, and step 5 still reports the real outcome.

# COMMAND ----------

try:
    spark_job_run_writer(spark, ctx.catalog, ctx.ops_schema)(summary)
except Exception as exc:  # noqa: BLE001 - auditing must not hide the job's real status
    print(f"[audit] WARNING: could not write job_run_audit row: {type(exc).__name__}: {exc}", file=sys.stderr)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Fail the job run if any task failed

# COMMAND ----------

check_job_run(summary, task_runs)
print(f"Job run {ctx.job_run_id} SUCCEEDED")
