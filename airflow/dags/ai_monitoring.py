"""ai_monitoring: weekly (and by hand), feature drift and table-search quality.

One task runs scripts/ai_monitoring.py, which writes edp_<stage>_features.ai_monitoring and one
CloudWatch metric; the alarm on that metric is in infra/stacks/orchestration.py. A breach does not
fail the run. It never creates the search domain (billed by the hour): without one, search is scored
with exact cosine on the stored vectors.
"""
import os
from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator
from edp_alerts import notify_failure

from airflow import DAG

STAGE = os.environ.get("EDP_STAGE", "beta")  # beta only: the feature tables exist in beta
SCHEDULE = "0 10 * * 1"  # Mondays, after the nightly run and metadata_refresh
SCRIPT = "/opt/airflow/repo/scripts/ai_monitoring.py"  # mounted by docker-compose.yaml

with DAG(
    dag_id="ai_monitoring",
    schedule=SCHEDULE,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5),
                  "on_failure_callback": notify_failure},  # [MEDIUM] to SNS
    tags=["monitoring"],
) as dag:
    BashOperator(
        task_id="monitor",
        bash_command=f"python {SCRIPT} --stage {STAGE}",
        append_env=True,
        execution_timeout=timedelta(minutes=30),
    )
