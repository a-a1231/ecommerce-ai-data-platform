"""metadata_refresh: weekly (and by hand), draft text for the Silver and Gold tables that are new or
changed, then wait for a person. Never publishes.

  detect_changes   hashes each table's Glue column list (names and types; Gold through its live
                   colour table) and compares it with s3 _metadata/refresh/state.json. A new or
                   changed table, or one named in the force_tables param, goes on. None: the run
                   stops here (ShortCircuit), nothing else starts, $0. With no state file yet it
                   writes the current columns as the baseline and stops: the reviewed sheet already
                   covers them, so the first run does not send 21 tables to the model.
  context, enrich  the context job and the enrich job (Nova) for ONLY those tables (--only)
  pending_review   the rows of the new or changed columns (all rows of a new or forced table) to
                   s3 _metadata/review/pending/<date>.csv, and one alert: how many rows wait
  update_state     writes the new hashes, only after every task above succeeded

There is no publish task: the drafts become Glue text only after the review PR is merged and the
publish job is run (glue/metadata_publish.py). A table that failed on the way keeps its old hash, so
the next run does it again (the enrich job skips an unchanged fact sheet, so that costs nothing).
Same non-deferrable GlueRunOperator pattern as the other DAGs: the retry state machine retries,
Airflow does not.
"""
import os
from datetime import datetime

import boto3
from airflow.models.param import Param
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from edp_alerts import notify_failure, notify_review
from edp_glue_run import glue_run
from edp_metadata import (
    build_pending_sheet,
    detect,
    finish,
    gold_models,
    only_arg,
    silver_bucket,
    table_names,
)
from edp_silver_config import silver_tables

from airflow import DAG

STAGE = os.environ.get("EDP_STAGE", "beta")  # the jobs exist in beta only
CONTEXT_JOB = f"edp-{STAGE}-metadata-context"
ENRICH_JOB = f"edp-{STAGE}-metadata-enrich"
SCHEDULE = "0 9 * * 1"  # Mondays, after the nightly run and the maintenance job have finished
# What the first task leaves for the others (XCom): the tables as a --only list, the plan, the state
ONLY = "{{ ti.xcom_pull(task_ids='detect_changes', key='only') }}"

DEFAULT_ARGS = {"on_failure_callback": notify_failure}  # [MEDIUM] to SNS


def detect_changes(ti, params):
    """True when at least one table needs a new draft. Returns False (skipping everything after
    it) when none does."""
    plan = detect(boto3.client("s3"), boto3.client("glue"),
                  table_names(silver_tables(), gold_models(), STAGE),
                  list(params.get("force_tables") or []), STAGE)
    if not plan:
        return False
    ti.xcom_push(key="only", value=only_arg(plan))
    ti.xcom_push(key="plan", value=plan)
    return True


def pending_review(ti, ds):
    """Build the pending sheet and send the alert. Raises (so update_state does not run) if either
    fails."""
    plan = ti.xcom_pull(task_ids="detect_changes", key="plan")
    key, rows = build_pending_sheet(boto3.client("s3"), silver_bucket(STAGE), plan, ds)
    notify_review(rows, key, sorted(plan))
    print(f"{rows} rows wait for review in s3://{silver_bucket(STAGE)}/{key}")


def update_state(ti):
    """Record the refreshed tables' columns, last: only when the drafts, the sheet and the alert are
    all done."""
    plan = ti.xcom_pull(task_ids="detect_changes", key="plan")
    finish(boto3.client("s3"), boto3.client("glue"), plan, STAGE)
    print(f"state updated for {len(plan)} table(s)")


with DAG(
    dag_id="metadata_refresh",
    schedule=SCHEDULE,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={"force_tables": Param([], type="array", items={"type": "string"},
                                  description="database.table names to refresh even if unchanged")},
    tags=["metadata"],
) as dag:
    detect_task = ShortCircuitOperator(task_id="detect_changes", python_callable=detect_changes)
    run_context = glue_run("run_context", CONTEXT_JOB, {"--stage": STAGE, "--only": ONLY})
    run_enrich = glue_run("run_enrich", ENRICH_JOB, {"--stage": STAGE, "--only": ONLY})
    review = PythonOperator(task_id="pending_review", python_callable=pending_review)
    save_state = PythonOperator(task_id="update_state", python_callable=update_state)
    detect_task >> run_context >> run_enrich >> review >> save_state
