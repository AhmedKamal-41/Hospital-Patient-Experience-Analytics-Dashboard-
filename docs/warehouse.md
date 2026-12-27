# Hospital warehouse refresh

The workflow fetches three CSVs from the [CMS Provider Data Catalog](https://data.cms.gov/provider-data/), validates a snapshot, replaces the raw tables and builds reporting tables. Each run stores file hashes, counts and timings. Separate working directories and databases keep development and scheduled runs independent.

## Run locally

From the repository root on Linux with Python 3.12, use a dedicated environment.

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements-warehouse.txt
export HOSPITAL_TARGET=local
.venv/bin/python -m src.warehouse fetch
.venv/bin/python -m src.warehouse benchmark --repeats 3
.venv/bin/python -m pytest tests/test_warehouse.py tests/test_measure_taxonomy.py
```

The benchmark repeats load, dbt build and verification against the same downloaded bytes. It fails if row counts, test counts or the ordered hospital score digest changes. Inspect `.warehouse/benchmark.json`. For a single refresh, run the [individual steps](../dbt/README.md). Avoid concurrent writers to the same database or working directory.

Each load validates the CSV headers, nonempty unique keys, file hashes, hospital references and survey answer formats. The full raw snapshot is replaced in one transaction so removed records disappear on reload. dbt then builds individual models. If a downstream test fails, check `dbt/target/run_results.json` before using those tables. The model builds are not a single transaction.

## Airflow

Use a separate Airflow environment to isolate its dependencies. This runs the actual DAG locally with Airflow's test runner.

```bash
python3.12 -m venv .airflow-venv
.airflow-venv/bin/python -m pip install apache-airflow==3.1.8 \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.1.8/constraints-3.12.txt
export AIRFLOW_HOME="$PWD/.airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export HOSPITAL_ROOT="$PWD" HOSPITAL_PYTHON="$PWD/.venv/bin/python"
export HOSPITAL_WORK="$PWD/.warehouse"
.airflow-venv/bin/airflow db migrate
.airflow-venv/bin/python -m unittest tests.test_airflow_dag
.airflow-venv/bin/python -c 'from dags.hospital_warehouse import dag; assert dag.test().state == "success"'
```

The [DAG](../dags/hospital_warehouse.py) schedules Monday at 06:00 UTC with two retries per task and one active run. To schedule it, install it in an Airflow deployment and configure workers with the same checkout, executable paths, shared storage and target. The test runner completes one manual run. It does not start a scheduler. Each successful step writes a JSON report under `HOSPITAL_WORK`. If a task fails, rerun the corresponding warehouse command privately for diagnostics.

## Snowflake setup

Use a dedicated database with a warehouse and a role allowed to create schemas, tables and temporary stages, load data and replace project tables. Provide the six [profile variables](../dbt/README.md) through the worker's secret store. Set `HOSPITAL_TARGET=snowflake` and run fetch, load, build and verify once. These commands write to the configured database and can consume credits.

The loader uses temporary Parquet files, PUT and COPY INTO. It reconciles every temporary table before starting the raw table overwrite transaction. The Snowflake profile and all 37 SQL files compiled offline using the following command with placeholder environment values. Mock cursor tests cover short copies and rollback. A live account is still needed to test permissions, file transfer, SQL execution and performance.

```bash
.venv/bin/dbt compile --profiles-dir dbt --project-dir dbt --target snowflake \
  --no-partial-parse --no-introspect --no-populate-cache
```

## Measured results

[Snapshot hashes and run records](warehouse-benchmark.json) from December 26, 2026. The live endpoint changes as CMS publishes new releases.

| CMS table | Input rows | Core rows |
| --- | ---: | ---: |
| Hospital information | 5,435 | 5,435 |
| Survey answers | 512,209 | 153,184 |
| Unplanned visits | 67,018 | 67,018 |
| Total | 584,662 | 225,637 |

The survey pivot recognizes two additional answer types, “Yes, definitely” and “Yes, somewhat.” Signed numeric parsing preserved 3,763 negative excess-days scores. Seven of the eight historical index measures were present. The six-measure threshold produced scores for 3,181 hospitals and suppressed 1,606. All 4,787 facility IDs, scores rounded to six decimals and dimension counts matched the PostgreSQL 16.2 reference. State counts matched across 53 states and territories, as did all 20 leaderboard entries.

| DuckDB run | Load | dbt build and 31 checks | Verify | Total |
| --- | ---: | ---: | ---: | ---: |
| 1 | 1.929 s | 6.923 s | 0.047 s | 8.899 s |
| 2 | 2.297 s | 6.491 s | 0.219 s | 9.007 s |
| 3 | 2.662 s | 6.253 s | 0.051 s | 8.966 s |

Median reload time was **8.966 seconds** including dbt startup. The separate Airflow 3.1.8 test completed all four tasks in **24.549 seconds** including CMS download and orchestration overhead. These are local measurements. No Snowflake timing was recorded.
