# Databricks notebook source
# MAGIC %md
# MAGIC # audit_smoke
# MAGIC
# MAGIC Health check for the audit framework: one audited task whose outcome is chosen by the `mode` parameter,
# MAGIC followed by `finalize_audit`. Run it after changing `audit.py`, `finalize.py` or the audit tables.
# MAGIC
# MAGIC | mode | expected task status | expected job status |
# MAGIC |---|---|---|
# MAGIC | `success` | SUCCEEDED | SUCCEEDED (green) |
# MAGIC | `skip` | SKIPPED | SUCCEEDED (green) |
# MAGIC | `fail` | FAILED | FAILED (red) |
# MAGIC | `exit` | SUCCEEDED (via `dbutils.notebook.exit`) | SUCCEEDED (green) |

# COMMAND ----------

import os
import sys

_src = os.path.abspath(os.path.join(os.getcwd(), ".."))
if _src not in sys.path:
    sys.path.insert(0, _src)

from city_lakehouse.common.audit import audit_run

dbutils.widgets.text("mode", "success")
mode = dbutils.widgets.get("mode")

# COMMAND ----------

with audit_run(spark, dbutils, pipeline_layer="ops", source_name="audit_smoke") as run:
    run.set(load_mode="full_refresh", metrics={"mode": mode})
    run.add(rows_read=spark.range(3).count())
    if mode == "skip":
        run.skip("Forced skip (mode=skip)")
    if mode == "fail":
        raise RuntimeError("Forced failure (mode=fail) to test finalize_audit")
    if mode == "exit":
        dbutils.notebook.exit("Forced notebook exit (mode=exit)")
    print(f"audit_smoke finished with mode={mode}")
