# Hospital Patient Experience Analytics Dashboard

This project turns public CMS hospital records into patient experience scores, state comparisons and hospital rankings. The original PostgreSQL pipeline supports Looker Studio. The warehouse pipeline adds a weekly Apache Airflow workflow, six dbt models and a choice of DuckDB or Snowflake.

**Measured locally on the October 2026 release** — 584,662 input rows across three CMS datasets, 31 passing dbt checks and 4,787 hospital index rows matching PostgreSQL. A complete Airflow test run took 24.55 seconds including download. Snowflake SQL compiled offline. Cloud execution remains unverified.

[Run the warehouse pipeline](docs/warehouse.md) · [Model definitions](dbt/README.md) · [Benchmark evidence](docs/warehouse-benchmark.json)

## Original PostgreSQL stack
- **Ingestion:** Python 3.11, `requests`, `pandas`
- **Warehouse:** PostgreSQL (`raw` / `core` / `marts` schemas)
- **Visualization:** Looker Studio
- **Source:** CMS Provider Data Catalog DKAN API (`data.cms.gov/provider-data/api/1`)

## Datasets (original v1 snapshot)
| 4x4 ID       | Dataset                          | Rows    | Role            |
|--------------|----------------------------------|---------|-----------------|
| `xubh-q36u`  | Hospital General Information     | 5,426   | Dimension       |
| `dgck-syfz`  | Patient Survey (HCAHPS)          | 325,652 | Fact (survey)   |
| `632h-zaca`  | Unplanned Hospital Visits        | 67,046  | Fact (readmits) |

## PostgreSQL quickstart
```bash
cp .env.example .env            # fill in secrets
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
psql -U postgres -f sql/00_init.sql -v app_password="'$(grep ^PGPASSWORD .env | cut -d= -f2)'"
```

## Layout
```
src/         # ingestion (CMS DKAN client, raw loader, core/marts builders)
sql/         # numbered, idempotent migrations
dashboards/  # Looker Studio config, screenshots
tests/       # pytest
scripts/     # one-off CLIs (refresh, backfill)
```
