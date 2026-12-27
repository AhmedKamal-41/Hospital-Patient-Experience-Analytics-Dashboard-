"""CMS full-snapshot refresh. Run from the repo root with python -m src.warehouse."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import time
import uuid
from contextlib import closing
from pathlib import Path
from urllib.parse import urlparse

import duckdb

from src.cms_client import CMSClient
from src.column_maps import DATASETS
from src.measure_taxonomy import parse_measure_id

ROOT = Path(__file__).resolve().parents[1]
PROJECT = ROOT / "dbt"
MODELS = (
    "core.hospitals",
    "core.patient_experience",
    "core.unplanned_visits",
    "marts.patient_experience_index",
    "marts.state_rankings",
    "marts.top_bottom_performers",
)


def atomic_json(path, obj):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, indent=2, sort_keys=True) + "\n")
    tmp.replace(path)


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def headers(name, path):
    with path.open(encoding="utf-8-sig", newline="") as f:
        cols = next(csv.reader(f), [])
    missing = set(DATASETS[name]["column_map"]) - set(cols)
    if missing or len(set(cols)) != len(cols):
        raise ValueError(
            f"{name}: duplicate headers or missing columns {sorted(missing)}"
        )


def fetch(work, client=None):
    """Never publish a partial download. A retry obtains a new complete snapshot."""
    client = client or CMSClient(timeout=120)
    info = {}
    with tempfile.TemporaryDirectory(dir=work) as tmp:
        for name, spec in DATASETS.items():
            url, modified = client.resolve_download(spec["dataset_id"])
            parsed = urlparse(url)
            if parsed.scheme != "https" or parsed.hostname != "data.cms.gov":
                raise ValueError(f"Unexpected download location for {name}")
            path = Path(tmp) / (name + ".csv")
            with (
                client.session.get(url, stream=True, timeout=(15, 120)) as response,
                path.open("wb") as out,
            ):
                response.raise_for_status()
                for chunk in response.iter_content(1024 * 1024):
                    out.write(chunk)
            headers(name, path)
            info[name] = {
                "dataset": spec["dataset_id"],
                "modified": str(modified),
                "sha256": digest(path),
                "bytes": path.stat().st_size,
            }
        for name in info:
            (Path(tmp) / (name + ".csv")).replace(work / (name + ".csv"))
        atomic_json(work / "snapshot.json", info)
    return info


def stage(con, work):
    """Read all fields as text, including ZIP and facility codes. Fail before replacing raw tables."""
    meta = json.loads((work / "snapshot.json").read_text())
    counts = {}
    for name, spec in DATASETS.items():
        path = work / (name + ".csv")
        if digest(path) != meta[name]["sha256"]:
            raise ValueError(f"{name}: source hash changed after fetch")
        headers(name, path)
        projection = ", ".join(f'"{k}" AS {v}' for k, v in spec["column_map"].items())
        con.execute(
            f"""CREATE TEMP TABLE incoming_{name} AS SELECT {projection}
                         FROM read_csv(?,header=true,all_varchar=true,delim=',',quote='"',
                                       escape='"',strict_mode=true)""",
            [str(path)],
        )
        keys = ", ".join(spec["pk_columns"])
        invalid = " OR ".join(
            f"nullif(trim({k}), '') is null" for k in spec["pk_columns"]
        )
        n, nkeys, bad = (
            con.execute(f"""select count(*), count(distinct ({keys})), count(*) filter (where {invalid})
                                  from incoming_{name}""").fetchone()
        )
        if not n or n != nkeys or bad:
            raise ValueError(
                f"{name}: empty input, duplicates or incomplete keys ({n}, {nkeys}, {bad})"
            )
        counts[name] = n
    for name in ("hcahps", "unplanned_visits"):
        if con.execute(f"""select 1 from incoming_{name} anti join incoming_hospital_general_info
                           using (facility_id) limit 1""").fetchone():
            raise ValueError(f"{name}: unknown hospital")
    for (key,) in con.execute(
        "select distinct hcahps_measure_id from incoming_hcahps"
    ).fetchall():
        parse_measure_id(key)
    return counts


def snowflake():
    import snowflake.connector

    cfg = {
        key: os.environ["SNOWFLAKE_" + key.upper()]
        for key in ("account", "user", "password", "role", "database", "warehouse")
    }
    return snowflake.connector.connect(
        **cfg, session_parameters={"QUERY_TAG": "cms_warehouse"}
    )


def publish_snowflake(con, cursor, tmp, counts):
    """Use a dedicated analytics database. Keep DDL outside the atomic DML refresh."""
    cursor.execute("CREATE SCHEMA IF NOT EXISTS RAW")
    cursor.execute("USE SCHEMA RAW")
    token = "cms_" + uuid.uuid4().hex
    cursor.execute(f"CREATE TEMPORARY STAGE {token}")
    writes = []
    for name, spec in DATASETS.items():
        path = Path(tmp) / (name + ".parquet")
        con.table("incoming_" + name).write_parquet(str(path), compression="snappy")
        fields = list(spec["column_map"].values())
        columns = ", ".join(fields)
        ddl = ", ".join(k + " VARCHAR" for k in fields)
        incoming = token + "_" + name
        cursor.execute(f"CREATE TEMPORARY TABLE {incoming} ({ddl})")
        cursor.execute(
            f"PUT '{path.resolve().as_uri()}' @{token}/{name}/ AUTO_COMPRESS=FALSE"
        )
        cursor.execute(f"""COPY INTO {incoming} FROM @{token}/{name}/
                 FILE_FORMAT=(TYPE=PARQUET) MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE ON_ERROR=ABORT_STATEMENT""")
        cursor.execute(f"SELECT COUNT(*) FROM {incoming}")
        if cursor.fetchone()[0] != counts[name]:
            raise ValueError(f"{name}: incomplete Snowflake load")
        cursor.execute(f"CREATE TABLE IF NOT EXISTS raw.{name} ({ddl})")
        writes.append(
            f"INSERT OVERWRITE INTO raw.{name} ({columns}) SELECT {columns} FROM {incoming}"
        )
    cursor.execute("BEGIN")
    try:
        for statement in writes:
            cursor.execute(statement)
        cursor.execute("COMMIT")
    except Exception:
        cursor.execute("ROLLBACK")
        raise


def load(work, target, dbpath):
    with duckdb.connect(str(dbpath) if target == "local" else ":memory:") as con:
        counts = stage(con, work)
        if target == "snowflake":
            with (
                tempfile.TemporaryDirectory(dir=work) as tmp,
                closing(snowflake()) as wh,
                wh.cursor() as cur,
            ):
                publish_snowflake(con, cur, tmp, counts)
        else:
            con.execute("BEGIN")
            con.execute("CREATE SCHEMA IF NOT EXISTS raw")
            for name, spec in DATASETS.items():
                con.execute(
                    f"CREATE OR REPLACE TABLE {spec['table']} AS FROM incoming_{name}"
                )
            con.execute("COMMIT")
    return {"rows": counts, "total": sum(counts.values())}


def build(target, dbpath):
    dbt = Path(sys.executable).with_name("dbt")
    if not dbt.exists():
        raise RuntimeError("Install dbt in the Python environment running this command")
    env = dict(
        os.environ,
        HOSPITAL_DUCKDB_PATH=str(dbpath),
        DBT_SEND_ANONYMOUS_USAGE_STATS="false",
    )
    subprocess.run(
        [
            str(dbt),
            "build",
            "--target",
            target,
            "--profiles-dir",
            str(PROJECT),
            "--project-dir",
            str(PROJECT),
        ],
        env=env,
        check=True,
    )
    results = json.loads((PROJECT / "target" / "run_results.json").read_text())[
        "results"
    ]
    failed = [r["unique_id"] for r in results if r["status"] not in ("success", "pass")]
    models = sum(r["unique_id"].startswith("model.") for r in results)
    tests = sum(r["unique_id"].startswith("test.") for r in results)
    if failed or models < len(MODELS) or not tests:
        raise ValueError(f"dbt results incomplete or failed: {failed}")
    return {"models": models, "tests": tests}


def verify(target, dbpath):
    with closing(
        snowflake()
        if target == "snowflake"
        else duckdb.connect(str(dbpath), read_only=True)
    ) as con:
        cur = con.cursor()
        rows = {
            name: cur.execute(f"select count(*) from {name}").fetchone()[0]
            for name in [s["table"] for s in DATASETS.values()] + list(MODELS)
        }
        if (
            not all(rows.values())
            or rows["core.hospitals"] != rows["raw.hospital_general_info"]
        ):
            raise ValueError(f"Insufficient data in warehouse: {rows}")
        result = cur.execute("""select facility_id,composite_score,n_dimensions_used
              from marts.patient_experience_index order by facility_id""").fetchall()
        scores = [
            (key, None if val is None else f"{val:.6f}", int(n))
            for key, val, n in result
        ]
        if any((n < 6) != (val is None) for _, val, n in scores):
            raise ValueError("Insufficiently supported score or missing valid score")
        scored = sum(val is not None for _, val, _ in scores)
        if not scored:
            raise ValueError("No hospital scores")
        return {
            "rows": rows,
            "scored": scored,
            "suppressed": len(scores) - scored,
            "scores_sha256": hashlib.sha256(json.dumps(scores).encode()).hexdigest(),
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action", choices=["fetch", "load", "build", "verify", "benchmark"]
    )
    parser.add_argument("--repeats", type=int, default=3)
    opts = parser.parse_args()
    if opts.repeats < 1:
        parser.error("repeats must be positive")
    work = Path(os.getenv("HOSPITAL_WORK", ROOT / ".warehouse")).resolve()
    work.mkdir(parents=True, exist_ok=True)
    dbpath = Path(os.getenv("HOSPITAL_DUCKDB_PATH", work / "hospital.duckdb")).resolve()
    target = os.getenv("HOSPITAL_TARGET", "local")
    if target not in ("local", "snowflake"):
        raise ValueError("HOSPITAL_TARGET must be local or snowflake")
    actions = {
        "fetch": lambda: fetch(work),
        "load": lambda: load(work, target, dbpath),
        "build": lambda: build(target, dbpath),
        "verify": lambda: verify(target, dbpath),
    }

    def measured(name):
        start = time.perf_counter()
        result = actions[name]()
        record = {
            "target": target,
            "seconds": round(time.perf_counter() - start, 3),
            "result": result,
        }
        atomic_json(work / (name + ".json"), record)
        print(json.dumps({name: record}), flush=True)
        return record

    if opts.action != "benchmark":
        measured(opts.action)
        return
    # Keep the download outside the timed loop. Each repetition uses identical source bytes.
    runs = []
    for _ in range(opts.repeats):
        r = {name: measured(name) for name in ("load", "build", "verify")}
        if runs and any(r[k]["result"] != runs[0][k]["result"] for k in r):
            raise ValueError("Result changed on replay")
        runs.append(r)
    atomic_json(
        work / "benchmark.json",
        {"snapshot": json.loads((work / "snapshot.json").read_text()), "runs": runs},
    )


if __name__ == "__main__":
    main()
