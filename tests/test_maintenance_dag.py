"""The maintenance DAG and its config, read as text (no Airflow needed; ci/check_dags.py loads
the DAG for real in CI)."""
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DAG = (ROOT / "airflow/dags/iceberg_maintenance.py").read_text()


def test_dag_runs_daily_after_the_nightly_loads_through_the_state_machine():
    assert 'dag_id="iceberg_maintenance"' in DAG and 'SCHEDULE = "30 8 * * *"' in DAG
    assert "catchup=False" in DAG and "max_active_runs=1" in DAG
    assert 'JOB_NAME = f"edp-{STAGE}-maintenance"' in DAG
    assert "from edp_glue_run import glue_run" in DAG  # the machine retries, so Airflow does not
    assert 'pool="glue_bronze"' in DAG and "notify_failure" in DAG
    assert "retries" not in re.sub(r'"""[\s\S]*?"""', "", DAG)  # none set here


def test_ci_dag_check_knows_the_dag():
    check = (ROOT / "ci/check_dags.py").read_text()
    assert 'MAINTENANCE = "iceberg_maintenance"' in check and "check_maintenance(stage)" in check


def test_every_table_in_the_config_has_a_sort_order_and_the_daily_ones_are_known():
    cfg = json.loads((ROOT / "config/maintenance/tables.json").read_text())
    for entry in cfg["tables"]:
        assert entry["sort_order"] and entry["table"].startswith("edp_{stage}_")
        if entry.get("daily"):
            # the role reaches Silver, perf and the one Bronze table the local Flink job fills
            assert entry["table"] in (
                "edp_{stage}_silver.orders", "edp_{stage}_bronze.funnel_events")
        else:
            assert entry["stages"] == ["beta"]  # the perf copy is a beta experiment
        if entry["table"].startswith("edp_{stage}_bronze."):
            assert entry["stages"] == ["beta"]  # no Bronze funnel table in gamma or prod
