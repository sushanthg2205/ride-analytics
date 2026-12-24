"""Ride Analytics incremental CDC and Gold publication pipeline."""

from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.operators.bash import BashOperator

RIDE_PYTHON = "/opt/airflow/ride-venv/bin/python"
RIDE_SCRIPTS = "/opt/ride-analytics/scripts"

default_args = {
    "owner": "ride-analytics",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="ride_analytics_incremental_pipeline",
    description="Incremental CDC, Silver processing and Gold publication",
    default_args=default_args,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["ride-analytics", "cdc", "medallion", "gold"],
) as dag:

    incremental_bronze = BashOperator(
        task_id="incremental_bronze",
        bash_command=f"""
        set -e
        {RIDE_PYTHON} -c '
from ride_analytics.cdc.incremental_bronze import run_incremental_bronze
run_incremental_bronze(batch_size=10000)
'
        """,
        do_xcom_push=False,
    )

    incremental_silver = BashOperator(
        task_id="incremental_silver",
        bash_command=f"""
        set -e
        {RIDE_PYTHON} -c '
from ride_analytics.cdc.incremental_silver_processor import run_incremental_silver
run_incremental_silver()
'
        """,
        do_xcom_push=False,
    )

    publish_gold = BashOperator(
        task_id="publish_gold",
        bash_command=f"""
        set -e
        {RIDE_PYTHON} -c '
from ride_analytics.gold.publisher import run_gold_publication
manifest = run_gold_publication()
print(manifest["gold_run_id"])
'
        """,
        do_xcom_push=True,
    )

    verify_gold = BashOperator(
        task_id="verify_gold",
        bash_command=(
            f"{RIDE_PYTHON} "
            f"{RIDE_SCRIPTS}/verify_gold_publication.py "
            "'{{ ti.xcom_pull(task_ids=\"publish_gold\") }}'"
        ),
        do_xcom_push=False,
    )

    incremental_bronze >> incremental_silver >> publish_gold >> verify_gold