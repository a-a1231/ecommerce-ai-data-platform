"""iceberg_maintenance: compact the Iceberg tables listed in config/maintenance/tables.json, daily.

One task starts the stage's maintenance Glue job (glue/iceberg_maintenance.py) through the retry
state machine, like the nightly loads (retries live there, so Airflow's are 0). The job rewrites the
data files of the last 7 days (sorted, about 128 MB each) and expires snapshots older than 7 days.
It runs in the "glue_bronze" pool, one Glue run at a time with the loads, and later in the day
than the nightly Bronze/Silver/Gold run, so it does not compete with a MERGE on the same table.
A one-time full run is started by hand: the job with --full true (and --only <table>).
"""
import os
from datetime import datetime

from edp_alerts import notify_failure
from edp_glue_run import glue_run

from airflow import DAG

STAGE = os.environ.get("EDP_STAGE", "beta")  # beta only for now: the job exists in beta
JOB_NAME = f"edp-{STAGE}-maintenance"
SCHEDULE = "30 8 * * *"  # after the nightly loads, which start at 05:00 and take under an hour

DEFAULT_ARGS = {"on_failure_callback": notify_failure}  # [MEDIUM] to SNS

with DAG(
    dag_id="iceberg_maintenance",
    schedule=SCHEDULE,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["maintenance", "silver"],
) as dag:
    glue_run(
        "compact",
        JOB_NAME,
        {"--stage": STAGE},
        pool="glue_bronze",
    )
