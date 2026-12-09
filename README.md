# city_lakehouse

A production-style Databricks lakehouse built on public Chicago city data. It ingests several public APIs,
models them bronze → silver → gold, and serves a star schema and dashboard. Every run is audited.

**Design goals:** everything version-controlled and deployed with Declarative Automation Bundles, observable
through run-level audit tables, and cheap to run (serverless compute only, target under $100/month).

> Status: in progress. The bundle skeleton is in place; the audit tables and first ingestion job are next.

## Data sources

| Source | API |
|---|---|
| Chicago 311 service requests | Socrata SODA (`data.cityofchicago.org`) |
| Chicago traffic crashes | Socrata SODA |
| Weather | Open-Meteo (CC BY 4.0) |
| Economic indicators | FRED (St. Louis Fed) |

## Architecture

```
Source API ──► landing volume (raw NDJSON, partitioned by ingest date)
           ──► bronze  (Auto Loader, availableNow; raw strings + ingestion metadata)
           ──► silver  (typed, de-duplicated, MERGE on business key; Lakeflow pipelines with expectations)
           ──► gold    (star schema: shared dim_date / dim_area, one fact per source, daily mart)
```

Every task writes START/END events to `ops.task_run_audit`. A final task in every job rolls them up into
`ops.job_run_audit` (rows read/written, watermarks, status, errors).

## Repository layout

| Path | Contents |
|---|---|
| `databricks.yml` | Bundle definition: variables (`catalog`, layer schemas) and `dev` / `prod` targets |
| `resources/` | One `<job_key>.job.yml` per job |
| `src/city_lakehouse/` | Shared Python modules (e.g. the audit helper) |
| `src/` | Notebooks and SQL used by jobs |
| `tests/` | `pytest` unit tests; `conftest.py` provides Spark fixtures via Databricks Connect |
| `fixtures/` | Small test data sets |

## Working with the project

Prerequisites: the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install) with an authenticated profile,
and [uv](https://docs.astral.sh/uv/) for Python dependencies.

```bash
uv sync --dev                    # install dev dependencies
databricks bundle validate       # check the bundle configuration
databricks bundle deploy         # deploy to the dev target (default)
databricks bundle run <job_key>  # run a job
uv run pytest                    # run unit tests
```

The `dev` target uses development mode: resources are prefixed `[dev <user>]` and schedules are paused.
Deploy to `prod` with `--target prod`.
