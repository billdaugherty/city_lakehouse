# CLAUDE.md: city_lakehouse

Read this first, then `AGENTS.md` (Databricks AI Tools setup).

## What this project is

A production-style **Databricks lakehouse portfolio project**. Its job is to show prospective
Databricks consulting clients clean, observable, low-cost data engineering. Everything should look like
something a client would pay for: version-controlled, deployed with bundles, audited, documented.

It ingests public data from several sources, then models it as bronze → silver → gold, with a
star schema in gold joined through shared dimensions.

**Hard constraints**
- **Budget: under $100/month total** (target is about $30–60 once on Azure). Use serverless compute, jobs with
  `availableNow` triggers, the smallest SQL warehouse with auto-stop, and no always-on clusters.
- **Current platform: Databricks Free Edition** (serverless-only, non-commercial). The plan is to move the `prod`
  target to **Azure Databricks** later. Keep code portable: no hard-coded catalogs, schemas or hosts.

## How to work with me (the owner)

- **I lead, you assist.** Propose a plan and explain the *why* before writing large amounts of code.
  Prefer small, reviewable steps. Ask before creating more than a couple of new files.
- I want to understand everything that goes in, because I'll explain it to clients. Briefly explain the key
  Databricks concepts you use.
- Work on a **feature branch** and leave merging to me. Never push to `main` directly.
- **Never deploy or run the `prod` target** unless I explicitly ask. `dev` is the default.
- Never print, log or commit secrets. Never touch `~/.databrickscfg`.

## Environment

| Item | Value |
|---|---|
| CLI profile | `free` (personal access token; OAuth does **not** work on Free Edition) |
| Workspace host | `https://dbc-b1975a82-0e29.cloud.databricks.com` |
| Catalog | `workspace` (Free Edition default; always via `${var.catalog}`) |
| Schemas | `bronze`, `silver`, `gold`, `ops` (already created except `ops`) |
| Landing volume | `/Volumes/workspace/bronze/landing/<source_name>/` |
| Secret scope | `project_keys` with keys `socrata_app_token`, `fred_api_key` |
| Editor | VSCodium + Databricks extension, connected via the `free` profile |
| Outbound internet | Works from notebooks (verified: Socrata, FRED and Open-Meteo all return 200) |

Common commands (the dev target is the default and already pinned to the `free` profile):
```bash
databricks bundle validate
databricks bundle deploy
databricks bundle run <job_key>
databricks bundle summary
```

## Bundle conventions (`databricks.yml`)

- Variables: `catalog`, `bronze_schema`, `silver_schema`, `gold_schema`, `ops_schema`, `warehouse_id` (looked up by
  name). Use these everywhere; never hard-code names.
  (The template's single `schema` variable and per-user schemas were removed on purpose: this is a solo project.)
- `dev` uses `mode: development` (prefixed `[dev …]`, schedules paused). `prod` currently also points at Free
  Edition to practise production deploys; later only `host` and `profile` change for Azure.
- One YAML per job in `resources/` (`<job_key>.job.yml`). Notebooks and code live in `src/`.
- Every job passes the same **standard parameters** so the audit helper can find run context:
  ```yaml
  parameters:
    - { name: catalog,       default: ${var.catalog} }
    - { name: ops_schema,    default: ${var.ops_schema} }   # where the audit helper writes
    - { name: bronze_schema, default: ${var.bronze_schema} }
    - { name: silver_schema, default: ${var.silver_schema} }
    - { name: gold_schema,   default: ${var.gold_schema} }
    - { name: job_id,        default: "{{job.id}}" }
    - { name: job_run_id,    default: "{{job.run_id}}" }
    - { name: job_name,      default: "{{job.name}}" }
    - { name: environment,   default: ${bundle.target} }
    - { name: code_version,  default: "${bundle.git.commit}" }   # last commit at deploy time (not uncommitted edits)
  ```
  Per-task `base_parameters`: `task_run_id: "{{task.run_id}}"`, `task_key: "{{task.name}}"`,
  `attempt_number: "{{task.execution_count}}"` (1-based). Every job ends with the shared finalize task:
  ```yaml
  - task_key: finalize_audit
    depends_on: [ { task_key: <every other task> } ]
    run_if: ALL_DONE
    notebook_task:
      notebook_path: ../src/ops/finalize_audit.py
      base_parameters: { trigger_type: "{{job.trigger.type}}" }
  ```
- Notebooks are `.py` files in Databricks source format (`# COMMAND ----------`). They import `city_lakehouse` by
  adding `../` (the deployed `src/`) to `sys.path` (no wheel while there are no third-party dependencies).
- Serverless retries a failed task once by default, and `max_retries: 0` set from the bundle is not applied (the zero
  is dropped), so a failed task and `finalize_audit` each run twice. Tasks must be safe to retry.
- Health check: `databricks bundle run audit_smoke --params mode=success|skip|fail|exit`.

## Data sources

| Source | API | Auth | Incremental strategy |
|---|---|---|---|
| Chicago 311 service requests | Socrata SODA, `https://data.cityofchicago.org/resource/v6vf-nfxy.json` | `X-App-Token` header | `last_modified_date`, ordered by `last_modified_date, sr_number` |
| Chicago traffic crashes | Socrata SODA (same portal; confirm dataset id) | `X-App-Token` | modified date; needs a spatial join to community area in silver |
| Weather | Open-Meteo `api.open-meteo.com/v1/forecast` + archive API | none (non-commercial, CC BY 4.0, attribution required) | daily, by date |
| Economic indicators | FRED `api.stlouisfed.org/fred/series/observations` | `api_key` param, `file_type=json` | monthly; values get revised, so keep vintages |

Socrata specifics: **keyset paging** (`$where` "after the last (`last_modified_date`, `sr_number`)", ordered by both,
until a short/empty page; never `$offset`, which skips rows when records change mid-run); retry 429/5xx and network
errors with backoff (honour `Retry-After`); timestamps are **Chicago local time with no timezone**
(`2026-12-07T00:13:34.000`, compared as fixed-width strings). Most values arrive as strings, but `duplicate` and
`legacy_record` are JSON booleans and `location` is a nested object; empty fields are omitted entirely. Fields seen
(verified 2026-12-08): `sr_number`, `sr_type`, `sr_short_code`, `created_department`, `owner_department`, `status`,
`origin`, `created_date`, `last_modified_date`, `closed_date`, `street_address`, `street_number/direction/name/type`,
`city`, `state`, `zip_code`, `ward`, `community_area`, `police_district/sector/beat`, `precinct`,
`electrical_district`, `electricity_grid`, `x_coordinate`, `y_coordinate`, `latitude`, `longitude`, `location`,
`duplicate`, `legacy_record`, `created_hour`, `created_day_of_week`, `created_month`.
**Source instability (seen 2026-12-08):** during a portal refresh the API returned 503s/read timeouts, and 359
records' `last_modified_date` moved *backwards* (we had already landed a newer version). Nothing was lost, but silver
must decide deliberately whether "latest `last_modified_date`" or "latest `_ingested_at`" wins.

## Architecture

```
Source API ──► landing volume (raw NDJSON, ingest_date=YYYY-MM-DD/)
            ──► bronze table (Auto Loader, availableNow, all strings + _ingested_at/_source_file)
            ──► silver table (typed, de-duplicated, MERGE on business key; Lakeflow Declarative Pipelines + expectations)
            ──► gold star schema
```

**Ingestion pattern (landing):** a state file `<source_root>/_state/watermark.json` stores the newest
incremental value landed. Each run pulls `> watermark − overlap_hours` (default 6); first run backfills
`backfill_days` (default 7), computed in the source's local time. The watermark is written **only after all pages
land** (temp file + `os.replace`, verified to work on Volumes). Duplicates from the overlap are expected; silver
removes them. Implemented in `src/city_lakehouse/ingest/socrata.py` (`SocrataSource` config + `land_incremental`,
tests in `tests/test_socrata.py`); a source's notebook only defines its `SocrataSource` and wraps the call in
`audit_run` (`src/ingest/chicago_311_land_raw.py`). Files: `ingest_date=<UTC date>/<UTC time>_<task_run_id>_pNNNN.json`,
so a file traces back to its audit row. A run with no new records ends SKIPPED.

**Gold ERD (agreed):**
- Shared dimensions: `dim_date` (date_key, calendar_date, month_key, day_of_week, is_holiday),
  `dim_area` (community_area_id, area_name, side_of_city, boundary)
- `dim_request_type` (311), `dim_series` (FRED)
- Facts: `fact_311_request` (one row per request), `fact_crash` (one row per crash), `fact_weather` (one row per day),
  `fact_econ` (one row per series per month; joins `dim_date` on `month_key`)
- Mart: `mart_daily_area` (date × area: requests_opened, crashes, precip_mm) for the dashboard

## Audit framework (designed; build this next)

Two **append-only** tables in `workspace.ops` (`delta.appendOnly = true`), with views on top. Parent/child is
**job → task, one-to-many on `job_run_id`**.

- `ops.task_run_audit`: child, **events**: one `START` and one `END` row per task run.
- `ops.job_run_audit`: parent; one row each time `finalize_audit` runs (repair runs append a newer row).
- `ops.v_task_runs`: START joined to the latest END per `task_run_id`; a START with no END shows as `NO_END_EVENT`.
- `ops.v_job_runs`: latest row per `job_run_id`.

`task_run_audit` columns: event_id, event_type (START/END), event_ts, event_date (generated), job_id, job_run_id,
task_run_id, job_name, task_key, attempt_number, environment, code_version, pipeline_layer
(landing/bronze/silver/gold/ops), source_name, target_object, status (RUNNING on START; SUCCEEDED/FAILED/SKIPPED on
END), error_class, error_message, load_mode (backfill/incremental/full_refresh), window_start, window_end,
watermark_before, watermark_after (watermarks/windows are STRING), rows_read, **rows_written, rows_inserted,
rows_updated, rows_deleted**, rows_rejected, files_written, bytes_written, api_calls, api_retries,
parameters (JSON string), metrics (JSON string). `CLUSTER BY (event_date, job_name)`.

`job_run_audit` columns: audit_id, job_id, job_run_id, job_name, environment, code_version, trigger_type,
started_at, ended_at, duration_seconds, status (SUCCEEDED/FAILED/PARTIAL), tasks_total, tasks_succeeded,
tasks_failed, tasks_no_end, rows_written_total, rows_inserted_total, rows_updated_total, rows_deleted_total,
finalized_at. `CLUSTER BY (job_name)`.

**Helper API** (`src/city_lakehouse/common/audit.py`, tests in `tests/test_audit.py`):
```python
with audit_run(spark, dbutils, pipeline_layer="landing", source_name="chicago_311", target_object=path) as run:
    run.set(load_mode=..., window_start=..., watermark_before=...)   # overwrite a value
    run.add(api_calls=1, files_written=1)                            # add to a counter
    run.skip("No new records")                                       # end as SKIPPED and leave the block at once
    with run.delta_metrics("workspace.silver.chicago_311"):          # rows inserted/updated/deleted/written
        spark.sql("MERGE INTO ...")
```
Rules: reads run context from widgets (no `job_run_id` → `environment="interactive"` and a generated `task_run_id`);
captures all widget values as `parameters`; writes START on enter and END on exit; on an exception, writes FAILED then
**re-raises**; a failure to write the audit row only prints a warning and never breaks the pipeline. `set`/`add` reject
unknown field names. `skip()` raises `SkipRun` (a `BaseException`, so `except Exception` can't swallow it).
`delta_metrics` records the table version on entry and sums `DESCRIBE HISTORY` operationMetrics of newer commits on
exit; it assumes one writer per table. Tagging commits via `spark.databricks.delta.commitInfo.userMetadata` was the
original design but **serverless rejects that conf** (`CONFIG_NOT_AVAILABLE`, verified 2026-12-08).
Verified in `audit_smoke` (2026-12-08): `dbutils.notebook.exit()` inside the block is recorded as SUCCEEDED;
`{{task.execution_count}}` fills `attempt_number`.

**`finalize_audit` task** (`src/ops/finalize_audit.py`, logic in `src/city_lakehouse/common/finalize.py`): the last
task in every job, `run_if: ALL_DONE`, depends on all other tasks. It reads `v_task_runs` for the run, keeps the
**latest attempt per `task_key`** (so a successful repair counts as fixed), appends a `job_run_audit` row, and
**raises `JobRunFailed` unless the status is SUCCEEDED**, because Databricks judges a run by its leaf tasks.
Status: SUCCEEDED (all tasks SUCCEEDED/SKIPPED), PARTIAL (some failed or have no END, some succeeded), FAILED (none
succeeded, or no audited task runs found). It does not write task events for itself. If it can't read the view it
fails; if it can't write its row it only warns.

Later: compare against `system.lakeflow.*` and `system.billing.usage` (if Free Edition exposes them) for cost per
run and runs that died without an END event.

## Current status

Done: CLI and VSCodium setup, schemas `bronze/silver/gold`, landing volume, secret scope and keys, API smoke test,
bundle skeleton with layer variables, ERD design, audit design (locked), template cleanup (sample notebook/job/tests,
`main` script entry removed; README rewritten), audit tables and views in `workspace.ops` (created by the `setup_ops`
job; deployed and run in dev), `audit.py` helper (unit tests run offline; verified end-to-end on serverless),
`finalize_audit` notebook + `audit_smoke` health-check job (all four modes verified in dev), Chicago 311 `land_raw`
(job `ingest_chicago_311`: land_raw → finalize_audit, daily 06:00 Chicago; dev backfill landed 35,000 rows, then an
incremental run 8,205 rows; no records missing versus the API).

Testing: `uv run pytest`. `tests/conftest.py` starts Databricks Connect only when a test requests the `spark` fixture,
so pure unit tests need no workspace. The `free` profile uses `auth_type=databricks-cli`, so the `databricks` binary
must be on PATH for Databricks Connect and the SDK.

Audit table notes for the helper: `event_id`/`audit_id` are UUID strings generated by the writer (no identity columns,
because tasks append concurrently); `job_id`/`job_run_id`/`task_run_id` are STRING (matches `system.lakeflow`);
`v_task_runs` pairs START/END on `task_run_id`, so interactive runs need a generated `task_run_id` too.

## Next steps (in order)

1. ~~**Clean up the template**~~ (done).
2. ~~**Audit tables**~~ (done: `src/ops/create_audit_tables.sql` + `resources/setup_ops.job.yml`).
3. ~~**`audit.py` helper**~~ (done).
4. ~~**`finalize_audit` notebook**~~ (done).
5. **Chicago 311 ingestion job** (`ingest_chicago_311`): ~~5a land_raw~~ (done). **5b `load_bronze`**: a generic Auto
   Loader notebook (`source_name` parameter; `cloudFiles` JSON, all strings, `availableNow`; `_ingested_at`,
   `_source_file`, `_rescued_data`; schema + checkpoint in the volume, excluding `_state/`; counts via
   `run.delta_metrics`), then chain land_raw → load_bronze → finalize_audit.
6. Generalise the Socrata ingestion; add traffic crashes, then weather and FRED.
7. Silver (Lakeflow + expectations), gold star schema, AI/BI dashboard, cost dashboard from system tables.
8. GitHub Actions: `bundle validate` on pull requests; later deploy.
9. Move `prod` to Azure Databricks.

## Style

- Python 3.12, `ruff` (line length 120). Short, readable notebooks with markdown cells explaining each step.
- Table names: `<layer>.<source>` in bronze/silver; `fact_`, `dim_`, `mart_` in gold; snake_case everywhere.
- Prefer reusable modules in `src/city_lakehouse/` over copy-pasted notebook code.
- Comment tables and columns in DDL. Keep everything idempotent so re-running is always safe.
