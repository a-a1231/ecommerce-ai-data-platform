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
POOLS = json.loads((ROOT / "airflow/pools.json").read_text())


def test_the_silver_loads_have_no_order_between_them_and_all_feed_dbt():
    assert "previous" not in DAG  # the old chain is gone
    assert "loads >> dbt_build" in DAG
    assert 'pool="glue_silver"' in DAG and 'pool="glue_bronze"' not in DAG


def test_dbt_keeps_the_default_trigger_rule_so_it_fails_closed():
    assert "trigger_rule" not in DAG  # default all_success: one failed load skips dbt_build


def test_the_pool_lets_four_loads_run_at_once_and_counts_deferred_tasks():
    assert len(list((ROOT / "config/silver").glob("*.json"))) > 4  # so the rest wait in the pool
    assert POOLS["glue_silver"]["slots"] == 4
    assert POOLS["glue_silver"]["include_deferred"] is True
    assert POOLS["glue_bronze"]["slots"] == 1  # Bronze and maintenance still one at a time


def test_the_dag_checker_wants_side_by_side_loads_and_the_pool():
    assert 'want [\'dbt_build\']' in CHECK or "want ['dbt_build']" in CHECK
    assert "must not wait for another Silver load" in CHECK
    assert re.search(r'pool="glue_silver"', CHECK)
    assert "glue_silver needs 4 slots" in CHECK


def test_silver_job_concurrency_matches_the_pool():
    common = (ROOT / "infra/stacks/common.py").read_text()
    assert "SILVER_CONCURRENT_RUNS = 4" in common
