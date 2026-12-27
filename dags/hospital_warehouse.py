"""Weekly CMS warehouse refresh. Workers share the repository and snapshot storage."""

from __future__ import annotations

import os
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.sdk import DAG, task


@task(do_xcom_push=False)
def run_stage(stage: str) -> None:
    """Run in the warehouse environment, keeping credentials out of task arguments and logs."""
    root = Path(os.environ.get("HOSPITAL_ROOT") or Path(__file__).resolve().parents[1])
    python = os.environ.get("HOSPITAL_PYTHON")
    if not python or not Path(python).is_absolute():
        raise ValueError(
            "Set HOSPITAL_PYTHON to the absolute path of the warehouse Python executable"
        )

    # The warehouse CLI inherits worker configuration. Database exceptions and
    # connection strings from the child must not be copied to Airflow logs.
    subprocess.run(
        [python, "-m", "src.warehouse", stage],
        cwd=root,
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        timeout=45 * 60,
    )


with DAG(
    dag_id="hospital_warehouse",
    description="Refresh CMS patient experience data and verify warehouse results.",
    start_date=datetime(2025, 1, 6, tzinfo=UTC),
    schedule="0 6 * * 1",
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=4),
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(minutes=46),
    },
    tags=["cms", "warehouse"],
) as dag:
    fetch = run_stage.override(task_id="fetch")("fetch")
    load = run_stage.override(task_id="load")("load")
    build = run_stage.override(task_id="build")("build")
    verify = run_stage.override(task_id="verify")("verify")
    fetch >> load >> build >> verify
