"""CI check: the Airflow DAGs load, and there is exactly one bronze_<source> DAG per config file.

Run from the repo root with EDP_CONFIG_DIR pointing at config/sources.
"""
import json
import os
import sys
from pathlib import Path

from airflow.models import DagBag

config_dir = Path(os.environ["EDP_CONFIG_DIR"])
bag = DagBag(dag_folder="airflow/dags", include_examples=False)
problems = [f"import error in {file}: {err}" for file, err in bag.import_errors.items()]

expected = []
for path in sorted(config_dir.glob("*.json")):
    try:
        expected.append(f"bronze_{json.loads(path.read_text())['source']}")
    except (ValueError, KeyError, TypeError) as err:
        problems.append(f"{path.name} is not a usable config: {err!r}")

if not expected:
    problems.append(f"no config files in {config_dir}")
for dag_id in sorted({d for d in expected if expected.count(d) > 1}):
    problems.append(f"two config files produce the DAG {dag_id}")
for dag_id in sorted(set(expected) - set(bag.dag_ids)):
    problems.append(f"no DAG {dag_id} (its config was skipped or failed to load)")
for dag_id in sorted(set(bag.dag_ids) - set(expected)):
    problems.append(f"DAG {dag_id} has no config file")

stage = os.environ.get("EDP_STAGE", "beta")
for dag_id in sorted(set(bag.dag_ids) & set(expected)):
    for task in bag.dags[dag_id].tasks:  # not get_dag(): that queries the (absent) metadata DB
        if getattr(task, "job_name", None) != f"edp-{stage}-bronze-load":
            problems.append(f"{dag_id}/{task.task_id}: job_name is {task.job_name!r}")
        if (task.script_args or {}).get("--stage") != stage:
            problems.append(f"{dag_id}/{task.task_id}: --stage is not {stage!r}")

if problems:
    print("\n".join(f"FAIL: {p}" for p in problems))
    sys.exit(1)
print(f"OK: {len(expected)} DAGs, one per config file: {', '.join(sorted(expected))}")
