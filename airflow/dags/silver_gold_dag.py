"""silver_gold: Bronze -> Silver (four Glue loads, in order) -> Gold (dbt build).

The Silver tables and the Bronze sources come from config/silver/*.json (sorted). Runs when every
one of those Bronze loads has produced fresh data (Datasets, not a clock). Fail closed: every task keeps the default trigger rule (all_success), so a
failed task skips everything after it; a failed dbt test fails dbt_build, which alerts.
"""
import os
from datetime import datetime, timedelta

from edp_silver_config import bronze_sources, silver_tables

from airflow.datasets import Dataset
from airflow.operators.bash import BashOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator

from airflow import DAG

STAGE = os.environ.get("EDP_STAGE", "beta")  # beta | gamma | prod
JOB_NAME = f"edp-{STAGE}-silver-load"
# Same URIs as the outlets in bronze_dags.py.
BRONZE_DATASETS = [Dataset(f"edp://{STAGE}/bronze/{source}") for source in bronze_sources()]
SILVER_TABLES = silver_tables()  # sorted; the loads run one after the other
# dbt has its own virtualenv (built in airflow/Dockerfile), never Airflow's own Python
DBT = "/home/airflow/dbt-venv/bin/dbt"
DBT_DIR = "/opt/airflow/dbt"
# glue/ is mounted here (docker-compose.yaml); dq_alerts.py puts the Gold errors and warnings
DQ_ALERTS = "/opt/airflow/edp_lib/dq_alerts.py"
RUN_RESULTS = "/tmp/dbt/target/run_results.json"


def alert(context):
    ti = context["task_instance"]
    run_id = context["run_id"]
    print(f"ALERT: {ti.dag_id} failed (run {run_id}, try {ti.try_number}). Log: {ti.log_url}")


with DAG(
    dag_id="silver_gold",
    schedule=BRONZE_DATASETS,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5), "on_failure_callback": alert},
    tags=["silver", "gold"],
) as dag:
    previous = None
    for table in SILVER_TABLES:
        load = GlueJobOperator(
            task_id=f"silver_{table}",
            job_name=JOB_NAME,
            script_args={"--table": table, "--stage": STAGE},
            wait_for_completion=True,
            stop_job_run_on_kill=True,  # a killed task stops its Glue run; retries stay
            pool="glue_bronze",  # the one Glue pool that exists today; the loads run one at a time
            execution_timeout=timedelta(minutes=40),
            # Glue allows one run per job and still counts a finished run for a few seconds,
            # so a back-to-back start can be refused; a short retry clears it.
            retries=3,
            retry_delay=timedelta(minutes=1),
            retry_exponential_backoff=True,
            max_retry_delay=timedelta(minutes=5),
        )
        if previous:
            previous >> load
        previous = load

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
    previous >> dbt_build
