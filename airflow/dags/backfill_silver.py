"""backfill_silver: re-run Silver for past days from Bronze, then rebuild Gold once. Manual only.

Trigger with params: start_date, end_date (YYYY-MM-DD, both included; the day is the Bronze
_change_ts date) and tables (default: every Silver config). One Glue run per (table, day), one at a
time (pool "backfill", 1 slot). Each run is `silver_load --backfill_day`: same clean, DQ, MERGE and
rollback as the nightly, but it records status 'backfill ...' so the nightly's read start does not
move. A MERGE from a backfill never overwrites a newer change (see merge_sql newest_wins).
After every chunk has passed: one blue-green Gold build (dbt/gold_build.sh).
Glue allows one run of the job at a time, so a chunk that starts while the nightly Silver load runs
is refused and retried (same retries as the nightly).
"""
import os
from datetime import date, datetime, timedelta

from airflow.decorators import task
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from edp_silver_config import silver_tables

from airflow import DAG

STAGE = os.environ.get("EDP_STAGE", "beta")  # beta | gamma | prod
JOB_NAME = f"edp-{STAGE}-silver-load"
SILVER_TABLES = silver_tables()
MAX_DAYS = 120  # a typo (year 2062) must not queue thousands of Glue runs
DBT = "/home/airflow/dbt-venv/bin/dbt"
DBT_DIR = "/opt/airflow/dbt"
DQ_ALERTS = "/opt/airflow/edp_lib/dq_alerts.py"
RUN_RESULTS = "/tmp/dbt/target/run_results.json"


def alert(context):
    ti = context["task_instance"]
    print(f"ALERT: {ti.dag_id}/{ti.task_id} failed (run {context['run_id']}, "
          f"map index {ti.map_index}, try {ti.try_number}). Log: {ti.log_url}")


def chunks(start, end, tables, stage=STAGE, known=SILVER_TABLES):
    """The Glue script_args of every (table, day): tables in order, days oldest first."""
    first, last = date.fromisoformat(str(start)), date.fromisoformat(str(end))
    if last < first:
        raise ValueError(f"end_date {last} is before start_date {first}")
    days = (last - first).days + 1
    if days > MAX_DAYS:
        raise ValueError(f"{days} days is more than the {MAX_DAYS} a backfill may cover")
    unknown = sorted(set(tables) - set(known))
    if unknown or not tables:
        raise ValueError(f"tables must be a non-empty subset of {known}, got {list(tables)}")
    return [
        {"--table": t, "--stage": stage, "--backfill_day": (first + timedelta(d)).isoformat()}
        for t in known if t in tables for d in range(days)
    ]


with DAG(
    dag_id="backfill_silver",
    schedule=None,  # manual only
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    params={
        "start_date": Param("2026-12-01", type="string", format="date"),
        "end_date": Param("2026-12-01", type="string", format="date"),
        "tables": Param(SILVER_TABLES, type="array",
                        items={"type": "string", "enum": SILVER_TABLES}),
    },
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5), "on_failure_callback": alert},
    tags=["silver", "gold", "backfill"],
) as dag:

    @task
    def plan(params=None):
        return chunks(params["start_date"], params["end_date"], params["tables"])

    load = GlueJobOperator.partial(
        task_id="silver_backfill",
        job_name=JOB_NAME,
        wait_for_completion=True,
        stop_job_run_on_kill=True,
        pool="backfill",  # one chunk at a time
        priority_weight=0,  # the nightly DAGs use 1 and 10
        execution_timeout=timedelta(minutes=40),
        # Glue still counts a finished run for a few seconds, and the waiting chunks all start the
        # moment a slot frees, so each refusal costs a retry: with the nightly's 3, chunks 5 and 6
        # of a 6-day run used them all up on refusals alone (seen on beta). Many short retries.
        retries=10,
        retry_delay=timedelta(minutes=1),
        max_retry_delay=timedelta(minutes=2),
    ).expand(script_args=plan())

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"rm -f {RUN_RESULTS}; "
            f"bash {DBT_DIR}/gold_build.sh; rc=$?; "
            f"python {DQ_ALERTS} {RUN_RESULTS}; exit $rc"
        ),
        append_env=True,
        env={
            "EDP_STAGE": STAGE,
            "DBT": DBT,
            "PY": "/home/airflow/dbt-venv/bin/python",
            "DBT_TARGET_PATH": "/tmp/dbt/target",
            "DBT_LOG_PATH": "/tmp/dbt/logs",
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        },
        priority_weight=0,
        execution_timeout=timedelta(minutes=60),
    )
    load >> dbt_build
