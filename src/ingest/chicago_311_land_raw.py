# Databricks notebook source
# MAGIC %md
# MAGIC # Chicago 311 → landing volume (`land_raw`)
# MAGIC
# MAGIC Pulls new and updated 311 service requests from the Socrata API and lands them **as received**
# MAGIC (newline-delimited JSON) in the bronze landing volume. Loading them into a bronze table is the next task.
# MAGIC
# MAGIC **Incremental window**
# MAGIC - `_state/watermark.json` in the volume remembers the newest `last_modified_date` landed so far.
# MAGIC - Each run pulls records modified after `watermark − overlap_hours`, so late updates aren't missed.
# MAGIC   The overlap creates some duplicates on purpose; silver de-duplicates them.
# MAGIC - First run (no state file): pulls the last `backfill_days` days.
# MAGIC - The watermark only moves after every page has landed, so a failed (or automatically retried) run just
# MAGIC   pulls the same window again.
# MAGIC
# MAGIC **Paging** uses *keyset* paging ("rows after the last `(last_modified_date, sr_number)` seen") instead of
# MAGIC `$offset`, so records updated mid-run can't shift pages and get skipped.
# MAGIC
# MAGIC **Output layout**
# MAGIC ```
# MAGIC /Volumes/<catalog>/<bronze_schema>/landing/chicago_311/
# MAGIC   ingest_date=2026-12-08/<utc-time>_<task_run_id>_p0001.json
# MAGIC   _state/watermark.json
# MAGIC ```
# MAGIC The logic lives in `city_lakehouse.ingest.socrata` (unit-tested); every run is recorded in `ops.task_run_audit`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Parameters
# MAGIC `catalog` and `bronze_schema` come from the job's standard parameters (no defaults, so names are never
# MAGIC hard-coded). The tuning knobs have defaults and can be overridden per task.

# COMMAND ----------

import os
import sys

_src = os.path.abspath(os.path.join(os.getcwd(), ".."))
if _src not in sys.path:
    sys.path.insert(0, _src)

from city_lakehouse.common.audit import audit_run
from city_lakehouse.ingest.socrata import SocrataSource, land_incremental

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("bronze_schema", "")
dbutils.widgets.text("landing_volume", "landing")
dbutils.widgets.text("backfill_days", "7")
dbutils.widgets.text("overlap_hours", "6")
dbutils.widgets.text("page_size", "5000")

catalog = dbutils.widgets.get("catalog")
bronze_schema = dbutils.widgets.get("bronze_schema")
if not (catalog and bronze_schema):
    raise ValueError("Set the catalog and bronze_schema parameters (the job passes them).")

SOURCE = SocrataSource(
    name="chicago_311",
    url="https://data.cityofchicago.org/resource/v6vf-nfxy.json",
    incremental_column="last_modified_date",
    key_column="sr_number",
    timezone="America/Chicago",
)
landing_root = f"/Volumes/{catalog}/{bronze_schema}/{dbutils.widgets.get('landing_volume')}/{SOURCE.name}"
print(f"Landing to: {landing_root}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Land new records (audited)
# MAGIC `audit_run` writes a START event now and an END event when the block finishes (SUCCEEDED, FAILED or SKIPPED),
# MAGIC including the window, watermarks, rows, files, bytes and API calls/retries.

# COMMAND ----------

app_token = dbutils.secrets.get("project_keys", "socrata_app_token")

with audit_run(spark, dbutils, pipeline_layer="landing", source_name=SOURCE.name, target_object=landing_root) as run:
    result = land_incremental(
        SOURCE,
        landing_root=landing_root,
        headers={"X-App-Token": app_token, "Accept": "application/json"},
        page_size=int(dbutils.widgets.get("page_size")),
        backfill_days=int(dbutils.widgets.get("backfill_days")),
        overlap_hours=int(dbutils.widgets.get("overlap_hours")),
        run=run,
    )
    if result.rows == 0:
        run.skip(f"No records modified after {result.window.since}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Summary

# COMMAND ----------

print(
    f"{result.window.load_mode}: {result.rows:,} rows in {result.files} file(s), "
    f"{result.api_calls} API call(s) ({result.api_retries} retried); "
    f"watermark {result.window.watermark_before} -> {result.watermark_after}"
)
