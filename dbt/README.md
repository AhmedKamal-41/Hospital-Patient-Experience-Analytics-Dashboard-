# Hospital analytics models

Run these commands from the repository root in the warehouse Python environment.
The loader prepares three CMS tables with text columns. The dbt project rebuilds
six tables and checks both raw inputs and reporting outputs.

```bash
export HOSPITAL_TARGET=local
export HOSPITAL_DUCKDB_PATH="$PWD/.warehouse/hospital.duckdb"
python -m src.warehouse fetch
python -m src.warehouse load
python -m src.warehouse build
python -m src.warehouse verify
```

To rerun just the models and checks on the same loaded data, use
`dbt build --profiles-dir dbt --project-dir dbt --target local`. Inspect
`dbt/target/run_results.json` for per-test results. Keep the DuckDB file closed
in other programs while the build runs.

For Snowflake, provide `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`,
`SNOWFLAKE_PASSWORD`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_WAREHOUSE` and
`SNOWFLAKE_ROLE` through the environment. Set `HOSPITAL_TARGET=snowflake`
before loading, building and verifying. For a direct dbt command, pass
`--target snowflake` explicitly. Use a separate database for each environment.
The project uses unquoted identifiers and fixed schema names. Rebuilding
replaces the project's tables in `core` and `marts`.

## Reporting rules

| Table | Grain and checks |
| --- | --- |
| `core.hospitals` | One hospital per facility ID. IDs and ZIP codes retain leading zeros. |
| `core.patient_experience` | One row per facility and survey measure root. Answer suffixes determine percentage columns. Unrecognized suffixes fail validation. |
| `core.unplanned_visits` | One row per facility and measure. The signed score and confidence bounds retain negative excess days in acute care. |
| `marts.patient_experience_index` | One row per hospital represented in the fixed measure set. Scores require six or more non-null components. |
| `marts.state_rankings` | Counts and percentile summaries include only scored hospitals with a state or territory. |
| `marts.top_bottom_performers` | Up to ten hospitals per direction. Facility ID breaks ties. Each row includes the component scores. |

The index uses the eight roots defined in `macros/cms.sql`. A new CMS release
may omit a root such as `H_QUIET`. The index averages the available scores with
equal weights and keeps the six-measure minimum. New roots remain in the core
table. When changing the definition, review the matching PostgreSQL queries and
`src/measure_taxonomy.py` together. The index is a project metric, distinct from
the overall hospital rating published by CMS.
