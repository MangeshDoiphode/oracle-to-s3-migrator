"""Airflow DAG: Oracle -> S3 (Iceberg) migration with checks, auto-resume and validation.

    check_source  ->  migrate  ->  validate  ->  summary

* check_source  Oracle reachable, table exists, S3 endpoint up (fails in seconds if not).
* migrate       Copies the slices and publishes to Iceberg. Airflow retries it up to 2 times,
                and each retry RESUMES: finished slices are not copied again.
* validate      Reconciles Oracle against the published table; fails the run on any mismatch.
* summary       Always runs (even after a failure) and prints progress + validation result.

The tasks run the project's own commands with its virtual environment, the same way MWAA
would trigger a job on EMR: Airflow orchestrates, the heavy lifting happens elsewhere.

Trigger it from the Airflow UI with "Trigger DAG w/ config" to set the params.
"""
from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

PROJECT = Path(os.environ.get("MIGRATOR_PROJECT_DIR", Path(__file__).resolve().parents[1]))
PYTHON = PROJECT / ".venv" / "bin" / "python"

sys.path.insert(0, str(PROJECT))  # to reuse the project's .env reader
from migrator import envfile  # noqa: E402

# Connection settings for the tasks come from the project's .env (never from the DAG code).
TASK_ENV = {**envfile.load(PROJECT / ".env"), "PYTHONUNBUFFERED": "1"}

CD = f'cd "{PROJECT}" && "{PYTHON}" -m '
CONFIG = ' --config "{{ params.config }}"'

# On the first try only, optionally stop after N slices to prove that the retry resumes.
SIMULATE = ("{% if params.simulate_failure_after | int > 0 and ti.try_number == 1 %}"
            " --simulate-failure-after {{ params.simulate_failure_after }}{% endif %}")

with DAG(
    dag_id="oracle_to_s3_migration",
    description="Copy an Oracle table to S3 as Iceberg, validate it, report",
    start_date=datetime(2026, 12, 1),
    schedule=None,              # manual trigger; e.g. "0 2 * * *" for 02:00 every night
    catchup=False,
    max_active_runs=1,          # two runs at once would share one progress file
    default_args={"owner": "mangesh", "retries": 0},
    params={
        "config": Param("configs/orders_wide.yaml", type="string",
                        description="Table config, relative to the project folder"),
        "simulate_failure_after": Param(0, type="integer", minimum=0,
                                        description="Testing: stop the first try after N slices (0 = off)"),
    },
    tags=["migration", "oracle", "iceberg"],
    doc_md=__doc__,
) as dag:
    check_source = BashOperator(
        task_id="check_source",
        bash_command=CD + "migrator.preflight" + CONFIG,
        env=TASK_ENV, append_env=True,
    )
    migrate = BashOperator(
        task_id="migrate",
        bash_command=CD + "migrator.run" + CONFIG + " --skip-validation" + SIMULATE,
        env=TASK_ENV, append_env=True,
        retries=2, retry_delay=timedelta(minutes=1),
        execution_timeout=timedelta(hours=3),
    )
    validate = BashOperator(
        task_id="validate",
        bash_command=CD + "migrator.validate" + CONFIG,
        env=TASK_ENV, append_env=True,
        execution_timeout=timedelta(hours=1),
    )
    summary = BashOperator(
        task_id="summary",
        bash_command=CD + "migrator.summary" + CONFIG,
        env=TASK_ENV, append_env=True,
        trigger_rule="all_done",   # runs whether the tasks before it passed or failed
    )

    check_source >> migrate >> validate >> summary
