"""silver_gold: Bronze -> Silver (the Glue loads, 4 at a time) -> Gold (dbt build).

The Silver tables and the Bronze sources come from config/silver/*.json (sorted). Runs when every
one of those Bronze loads has produced fresh data (Datasets, not a clock). Fail closed: every task keeps the default trigger rule (all_success), so a
failed Silver load skips dbt_build (it needs all four to succeed); a failed dbt test fails dbt_build, which alerts.
"""
import os
from datetime import datetime, timedelta

from edp_alerts import notify_failure
from edp_glue_run import glue_run
from edp_silver_config import bronze_sources, silver_tables

from airflow.datasets import Dataset
from airflow.operators.bash import BashOperator

from airflow import DAG

STAGE = os.environ.get("EDP_STAGE", "beta")  # beta | gamma | prod
JOB_NAME = f"edp-{STAGE}-silver-load"
# Same URIs as the outlets in bronze_dags.py.
BRONZE_DATASETS = [Dataset(f"edp://{STAGE}/bronze/{source}") for source in bronze_sources()]
SILVER_TABLES = silver_tables()  # sorted; the loads run side by side (pool glue_silver: 4 at a time)
# dbt has its own virtualenv (built in airflow/Dockerfile), never Airflow's own Python
DBT = "/home/airflow/dbt-venv/bin/dbt"
DBT_DIR = "/opt/airflow/dbt"
# glue/ is mounted here (docker-compose.yaml); dq_alerts.py puts the Gold errors and warnings
DQ_ALERTS = "/opt/airflow/edp_lib/dq_alerts.py"
RUN_RESULTS = "/tmp/dbt/target/run_results.json"




DEFAULT_ARGS = {
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": notify_failure,  # after the last retry: [MEDIUM] to SNS
}

with DAG(
    dag_id="silver_gold",
    schedule=BRONZE_DATASETS,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["silver", "gold"],
) as dag:
    loads = [
        glue_run(
            f"silver_{table}",
            JOB_NAME,
            {"--table": table, "--stage": STAGE},
            # 4 slots = the job's max concurrent runs (infra SILVER_CONCURRENT_RUNS)
            pool="glue_silver",
        )
        for table in SILVER_TABLES
    ]

    dbt_build = BashOperator(
        task_id="dbt_build",
        # Publish dbt's errors and warnings whether it passed or not, then keep its exit code.
        # The old results file goes first, so a build that writes none publishes nothing.
        bash_command=(
            f"rm -f {RUN_RESULTS}; "
            f"bash {DBT_DIR}/gold_build.sh; rc=$?; "
            f"python {DQ_ALERTS} {RUN_RESULTS}; exit $rc"
        ),
        # append_env keeps the AWS variables the Glue tasks use; the paths keep the mount untouched
        append_env=True,
        env={
            "EDP_STAGE": STAGE,
            # gold_build.sh: build into the colour that is not live, switch only if all pass
            "DBT": DBT,
            "PY": "/home/airflow/dbt-venv/bin/python",
            "DBT_TARGET_PATH": "/tmp/dbt/target",
            "DBT_LOG_PATH": "/tmp/dbt/logs",
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        },
        execution_timeout=timedelta(minutes=60),
    )
    loads >> dbt_build  # all_success: one failed load and dbt never runs
