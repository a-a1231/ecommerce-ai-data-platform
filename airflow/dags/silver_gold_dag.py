"""silver_gold: Bronze -> Silver (the Glue loads, 4 at a time) -> publish table text -> Gold (dbt build).

The Silver tables and the Bronze sources come from config/silver/*.json (sorted). Runs when every
one of those Bronze loads has produced fresh data (Datasets, not a clock). Fail closed: the loads
and dbt_build keep the default trigger rule (all_success), so a failed Silver load skips dbt_build
(it needs every load to succeed); a failed dbt test fails dbt_build, which alerts.

publish_metadata (beta only) runs after the loads and before Gold: a Silver load rewrites each
table in the Glue Catalog and drops its description and most column comments, so the job
glue/metadata_publish.py writes the reviewed text back (about a minute, nothing to do when it
already matches). Its failure alerts but must not block Gold: publish_settled runs once publish
has ended in any state, and dbt_build waits for it as well as for the loads themselves, so a failed
load still stops Gold and a failed publish does not.

embed_metadata (beta only) runs after dbt_build, which itself runs after publish_metadata: it embeds
the approved text of the tables whose text changed (glue/metadata_embed.py; the fingerprint skip
makes a night with no change cost nothing), then reload_search_index loads the profiles into the
search domain if one exists ("no domain" otherwise). Both may fail without failing the run:
embed_settled runs once they have ended in any state, and chain_done, the run's last task, needs
dbt_build and embed_settled, so a failed dbt_build still fails the run and a failed embed does not.

feature_build (beta only) runs after dbt_build, beside embed_metadata: the daily ML features
(glue/feature_build.py, docs/features.md) for the default range, the days since the last one
written. feature_ingest (the new days into the Feature Store, glue/feature_ingest.py) is OFF
(FEATURE_INGEST = False, Day 11 Task 8: the online store was torn down). A failure alerts (the state machine and the DAG's failure
callback) but blocks nothing: the embed chain does not wait for it, feature_settled ends in
any state, and chain_done waits for it.

build_agent_views (beta only) runs after dbt_build, beside the embed and feature chains: it rebuilds
the masked agent tables of the Text-to-SQL agent from the Gold views (scripts/build_agent_views.py,
docs/text_to_sql.md). A failure alerts but blocks nothing: agent_settled ends in any state and
chain_done waits for it.
"""
import os
from datetime import datetime, timedelta

from edp_alerts import notify_failure
from edp_glue_run import glue_run
from edp_metadata import reload_search_index
from edp_silver_config import bronze_sources, silver_tables

from airflow.datasets import Dataset
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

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
# The reviewed table text (review/metadata_review.csv). The job and its sheet exist in beta only.
PUBLISH = STAGE == "beta"
PUBLISH_JOB = f"edp-{STAGE}-metadata-publish"
PUBLISH_ARGS = {
    "--stage": STAGE,
    "--reviewer": "akshay",
    "--csv_key": "_metadata/review/metadata_review.csv",
}
EMBED_JOB = f"edp-{STAGE}-metadata-embed"
EMBED_ARGS = {"--stage": STAGE}
FEATURES = STAGE == "beta"
FEATURES_JOB = f"edp-{STAGE}-feature-build"
FEATURES_ARGS = {"--stage": STAGE}  # no dates: the days after the last one written
# The Feature Store's online groups are gone (Day 11 Task 8); the ingest job, its role and the offline
# tables stay. Switch the task back on only together with the feature groups (docs/features.md).
FEATURE_INGEST = False
INGEST_JOB = f"edp-{STAGE}-feature-ingest"
INGEST_ARGS = {"--stage": STAGE}  # no dates: the days after the last one sent (the watermark)
AGENT_VIEWS = STAGE == "beta"
AGENT_SCRIPT = "/opt/airflow/repo/scripts/build_agent_views.py"  # mounted by docker-compose.yaml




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
    if PUBLISH:
        publish = glue_run("publish_metadata", PUBLISH_JOB, PUBLISH_ARGS)
        # Runs when publish has ended in any state (also when it was skipped because a load failed;
        # dbt_build then still stops, on the load).
        publish_settled = EmptyOperator(
            task_id="publish_settled", trigger_rule=TriggerRule.ALL_DONE
        )
        loads >> publish >> publish_settled >> dbt_build
        # After Gold (which is after publish): embed the approved text, reload the search index.
        # A failure of either alerts (the DAG's failure callback) but fails nothing else.
        embed = glue_run("embed_metadata", EMBED_JOB, EMBED_ARGS)
        reload_index = PythonOperator(
            task_id="reload_search_index", python_callable=reload_search_index, retries=0
        )
        embed_settled = EmptyOperator(task_id="embed_settled", trigger_rule=TriggerRule.ALL_DONE)
        # The last task: a failed dbt_build leaves it upstream_failed (so the run fails); embed and
        # reload end in embed_settled, which always succeeds.
        chain_done = EmptyOperator(task_id="chain_done")
        dbt_build >> embed >> reload_index >> embed_settled
        if FEATURES:
            features = glue_run("feature_build", FEATURES_JOB, FEATURES_ARGS)
            feature_settled = EmptyOperator(
                task_id="feature_settled", trigger_rule=TriggerRule.ALL_DONE
            )
            if FEATURE_INGEST:
                # the Feature Store (glue/feature_ingest.py): only the days not sent yet, after
                # feature_build; a failure of either alerts and feature_settled (all_done) still
                # lets the run end.
                ingest = glue_run("feature_ingest", INGEST_JOB, INGEST_ARGS)
                dbt_build >> features >> ingest >> feature_settled
            else:
                dbt_build >> features >> feature_settled
            [dbt_build, embed_settled, feature_settled] >> chain_done
        else:
            [dbt_build, embed_settled] >> chain_done
        if AGENT_VIEWS:
            # The masked copies for the Text-to-SQL agent, rebuilt from the new Gold. The script
            # reads semantic/*.yaml and the salt in SSM; a failure alerts, Gold stays as it is.
            agent_views = BashOperator(
                task_id="build_agent_views",
                bash_command=f"python {AGENT_SCRIPT} --stage {STAGE}",
                append_env=True,
                env={"EDP_REPO_DIR": "/opt/airflow/repo"},
                execution_timeout=timedelta(minutes=30),
            )
            agent_settled = EmptyOperator(
                task_id="agent_settled", trigger_rule=TriggerRule.ALL_DONE
            )
            dbt_build >> agent_views >> agent_settled >> chain_done
