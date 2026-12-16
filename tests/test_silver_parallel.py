"""silver_gold runs its Silver loads side by side (4 at a time), then dbt only if all succeeded.
Airflow is not installed locally, so the DAG file and the checker are read as text (CI's dag-check
imports it)."""
from __future__ import annotations

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DAG = (ROOT / "airflow/dags/silver_gold_dag.py").read_text()
CHECK = (ROOT / "ci/check_dags.py").read_text()
LAKEHOUSE = (ROOT / "infra/stacks/lakehouse.py").read_text()
POOLS = json.loads((ROOT / "airflow/pools.json").read_text())


def test_the_silver_loads_have_no_order_between_them_and_all_feed_dbt():
    assert "previous" not in DAG  # the old chain is gone
    assert "loads >> dbt_build" in DAG
    assert 'pool="glue_silver"' in DAG and 'pool="glue_bronze"' not in DAG


def test_dbt_keeps_the_default_trigger_rule_so_it_fails_closed():
    # default all_success: one failed load skips dbt_build. The only other rule in the file is the
    # publish gate's, the embed gate's and the feature gate's (below), and the loads feed dbt_build
    # directly.
    assert DAG.count("trigger_rule=") == 3 and "TriggerRule.ALL_DONE" in DAG
    assert "loads >> dbt_build" in DAG
    dbt_block = DAG[DAG.index("dbt_build = BashOperator"):DAG.index("loads >> dbt_build")]
    assert "trigger_rule" not in dbt_block


# ---------- the publish step: after the loads, before Gold, never blocking Gold ----------
def test_publish_runs_after_the_loads_and_before_gold_through_a_gate():
    assert "loads >> publish >> publish_settled >> dbt_build" in DAG
    assert 'publish_settled = EmptyOperator(\n            task_id="publish_settled", ' \
        "trigger_rule=TriggerRule.ALL_DONE" in DAG  # the gate runs once publish has ended, any way


def test_publish_is_a_glue_run_of_the_publish_job_with_the_reviewer_and_the_sheet_key():
    assert 'glue_run("publish_metadata", PUBLISH_JOB, PUBLISH_ARGS)' in DAG
    assert 'PUBLISH_JOB = f"edp-{STAGE}-metadata-publish"' in DAG
    assert '"--reviewer": "akshay"' in DAG
    assert '"--csv_key": "_metadata/review/metadata_review.csv"' in DAG
    assert '"--stage": STAGE' in DAG
    publish_call = DAG[DAG.index("publish = glue_run"):DAG.index("# Runs when")]
    assert "pool=" not in publish_call  # it must not take one of the Silver job's four slots


def test_publish_exists_in_beta_only_because_the_job_and_sheet_do():
    assert 'PUBLISH = STAGE == "beta"' in DAG and "if PUBLISH:" in DAG
    for stage in ("gamma", "prod"):
        assert f"edp-{stage}-metadata-publish" not in LAKEHOUSE


def test_a_failed_publish_alerts_and_does_not_block_gold():
    # the failure alerts twice: the state machine sends [HIGH] for a failed run, and the task
    # keeps the DAG's on_failure_callback; the gate keeps Gold running
    assert '"on_failure_callback": notify_failure' in DAG
    assert "retries=0" in (ROOT / "airflow/dags/edp_glue_run.py").read_text()  # no Airflow retries
    assert "publish_settled" in DAG and "must not block Gold" in DAG


def test_the_dag_checker_enforces_the_publish_shape():
    needs = ("publish_metadata", "publish_settled", "all_done", "its failure must not block Gold",
             "must not take a Silver pool slot", '"--reviewer": "akshay"',
             'if stage == "beta" else []')
    for need in needs:
        assert need in CHECK, need
    # a failed load still stops Gold: dbt_build keeps every load as a direct upstream
    assert "dbt_build keeps every load as a direct upstream" in CHECK


def test_the_pool_lets_four_loads_run_at_once_and_counts_deferred_tasks():
    assert len(list((ROOT / "config/silver").glob("*.json"))) > 4  # so the rest wait in the pool
    assert POOLS["glue_silver"]["slots"] == 4
    assert POOLS["glue_silver"]["include_deferred"] is True
    assert POOLS["glue_bronze"]["slots"] == 1  # Bronze and maintenance still one at a time


def test_the_dag_checker_wants_side_by_side_loads_and_the_pool():
    assert "downstream is {got}, want {sorted(after_load)}" in CHECK
    assert "must not wait for another Silver load" in CHECK
    assert re.search(r'pool="glue_silver"', CHECK)
    assert "glue_silver needs 4 slots" in CHECK


def test_silver_job_concurrency_matches_the_pool():
    common = (ROOT / "infra/stacks/common.py").read_text()
    assert "SILVER_CONCURRENT_RUNS = 4" in common
