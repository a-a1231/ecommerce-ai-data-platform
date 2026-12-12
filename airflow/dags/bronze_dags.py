"""One Airflow DAG per source, generated from config/sources/*.json."""
import json
import logging
import os
from datetime import datetime, timedelta
from pathlib import Path

from edp_silver_config import bronze_sources

from airflow import DAG
from airflow.datasets import Dataset
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator

log = logging.getLogger(__name__)
CONFIG_DIR = Path(os.environ["EDP_CONFIG_DIR"])
SCHEDULES = {"nightly": "0 5 * * *", "every_15_min": "*/15 * * * *"}
STAGE = os.environ.get("EDP_STAGE", "beta")  # beta | gamma | prod
JOB_NAME = f"edp-{STAGE}-bronze-load"
# Sources the silver_gold DAG waits for (from config/silver/*.json). Their load task announces fresh
# Bronze data with a Dataset; silver_gold_dag.py builds the same URIs from the same helper.
SILVER_SOURCES = bronze_sources()


def bronze_dataset(source):
    return Dataset(f"edp://{STAGE}/bronze/{source}")


def alert(context):
    ti = context["task_instance"]
    print(f"ALERT: {ti.dag_id} failed (run {context['run_id']}, try {ti.try_number}). Log: {ti.log_url}")


for path in sorted(CONFIG_DIR.glob("*.json")):
    try:
        config = json.loads(path.read_text())
        source = config["source"]

        with DAG(
            dag_id=f"bronze_{source}",
            schedule=SCHEDULES[config["schedule"]],
            start_date=datetime(2026, 12, 1),
            catchup=False,
            max_active_runs=1,
            default_args={"retries": 1, "retry_delay": timedelta(minutes=5), "on_failure_callback": alert},
            tags=["bronze", source],
        ) as dag:
            GlueJobOperator(
                task_id="load_to_bronze",
                job_name=JOB_NAME,
                script_args={
                    "--source": source,
                    "--stage": STAGE,
                    "--scheduled_at": "{{ data_interval_end }}",
                },
                priority_weight=10 if config["schedule"] == "every_15_min" else 1,
                outlets=[bronze_dataset(source)] if source in SILVER_SOURCES else None,
                wait_for_completion=True,
                stop_job_run_on_kill=True,  # a killed task stops its Glue run; retries stay
                pool="glue_bronze",
                execution_timeout=timedelta(minutes=40),
                # Glue allows one run per job and still counts a finished run for a few seconds,
                # so a back-to-back start can be refused; a short retry clears it.
                retries=3,
                retry_delay=timedelta(minutes=1),
                retry_exponential_backoff=True,
                max_retry_delay=timedelta(minutes=5),
            )

        globals()[dag.dag_id] = dag
    except Exception as err:  # one bad config must not hide the other DAGs
        log.error("skipping %s: %s", path.name, err)
