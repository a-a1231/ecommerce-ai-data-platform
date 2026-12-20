"""CI check: the Airflow DAGs load, there is exactly one bronze_<source> DAG per config file, and
the silver_gold DAG (the one DAG without a config file) has the agreed shape.

Run from the repo root with EDP_CONFIG_DIR pointing at config/sources and EDP_SILVER_CONFIG_DIR at
config/silver. The Silver tables and the Bronze Datasets silver_gold waits for come from the Silver
configs (sorted), so a new Silver table needs only a config file.
"""
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, "airflow/dags")
from airflow.models import DagBag  # noqa: E402
from edp_silver_config import bronze_sources, silver_tables  # noqa: E402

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
SILVER_GOLD = "silver_gold"  # not built from a config file
BACKFILL = "backfill_silver"  # nor this one
MAINTENANCE = "iceberg_maintenance"  # nor this one
REFRESH = "metadata_refresh"  # nor this one
MONITORING = "ai_monitoring"  # weekly feature drift and search quality
NO_CONFIG = {SILVER_GOLD, BACKFILL, MAINTENANCE, REFRESH, MONITORING}
for dag_id in sorted(set(bag.dag_ids) - set(expected) - NO_CONFIG):
    problems.append(f"DAG {dag_id} has no config file")

stage = os.environ.get("EDP_STAGE", "beta")


def glue_run_problems(where, task, job, pool=None):
    """A nightly Bronze or Silver load starts the stage's retry state machine and waits for it.
    Retries live only in the state machine, so Airflow's are 0."""
    out = []
    if type(task).__name__ != "GlueRunOperator":
        return [f"{where}: is a {type(task).__name__}, want GlueRunOperator"]
    if "StepFunctionStartExecutionOperator" not in [c.__name__ for c in type(task).__mro__]:
        return [f"{where}: GlueRunOperator must start a Step Functions execution"]
    if not str(task.state_machine_arn).endswith(f":stateMachine:edp-{stage}-glue-run"):
        out.append(f"{where}: state machine is {task.state_machine_arn!r}")
    if (task.input or {}).get("job_name") != job:
        out.append(f"{where}: job_name is {(task.input or {}).get('job_name')!r}, want {job!r}")
    if task.deferrable:  # aiobotocore cannot read the laptop's aws login session (edp_glue_run.py)
        out.append(f"{where}: must not be deferrable on the laptop; GlueRunOperator polls itself")
    if task.retries != 0:
        out.append(f"{where}: retries is {task.retries}, must be 0 (the state machine retries)")
    if pool and task.pool != pool:
        out.append(f"{where}: pool is {task.pool!r}, want {pool!r}")
    return out

for dag_id in sorted(set(bag.dag_ids) & set(expected)):
    for task in bag.dags[dag_id].tasks:  # not get_dag(): that queries the (absent) metadata DB
        problems.extend(
            glue_run_problems(f"{dag_id}/{task.task_id}", task, f"edp-{stage}-bronze-load")
        )
        if (task.input.get("arguments") or {}).get("--stage") != stage:
            problems.append(f"{dag_id}/{task.task_id}: --stage is not {stage!r}")


def check_silver_gold(stage):
    """silver_gold: a Silver load per config (sorted) side by side in glue_silver, then (beta only)
    publish_metadata, then dbt_build only after all of the loads, on their Bronze Datasets.
    publish_metadata may fail without stopping Gold (publish_settled, trigger rule all_done); a
    failed load must still stop it."""
    dag = bag.dags.get(SILVER_GOLD)
    if dag is None:
        problems.append(f"no DAG {SILVER_GOLD}")
        return
    tables = silver_tables()
    if tables != sorted(tables):
        problems.append(f"{SILVER_GOLD}: the Silver table list is not sorted: {tables}")
    publish = ["publish_metadata", "publish_settled"] if stage == "beta" else []
    # feature_ingest is OFF (Day 11 Task 8, FEATURE_INGEST in the DAG): the online store is gone
    embed = (["embed_metadata", "reload_search_index", "embed_settled", "feature_build",
              "feature_settled", "build_agent_views", "agent_settled", "chain_done"]
             if stage == "beta" else [])
    ids = [f"silver_{t}" for t in tables] + publish + ["dbt_build"] + embed
    if sorted(t.task_id for t in dag.tasks) != sorted(ids):
        got = sorted(t.task_id for t in dag.tasks)
        problems.append(f"{SILVER_GOLD}: tasks are {got}, want {ids}")
        return
    by_id = {t.task_id: t for t in dag.tasks}
    silver_ids = [f"silver_{t}" for t in tables]
    after_load = {"dbt_build"} | ({"publish_metadata"} if publish else set())
    for here in silver_ids:  # side by side: each load feeds dbt_build (and publish) and no load
        if set(by_id[here].downstream_task_ids) != after_load:
            got = sorted(by_id[here].downstream_task_ids)
            problems.append(f"{SILVER_GOLD}/{here}: downstream is {got}, want {sorted(after_load)}")
        if by_id[here].upstream_task_ids:
            problems.append(f"{SILVER_GOLD}/{here}: must not wait for another Silver load")
    want_after_dbt = (
        {"embed_metadata", "feature_build", "build_agent_views", "chain_done"} if embed else set())
    if set(by_id["dbt_build"].downstream_task_ids) != want_after_dbt:
        problems.append(f"{SILVER_GOLD}/dbt_build: downstream is "
                        f"{sorted(by_id['dbt_build'].downstream_task_ids)}, want "
                        f"{sorted(want_after_dbt)}")
    # dbt_build keeps every load as a direct upstream (all_success), so a failed load stops Gold
    if set(by_id["dbt_build"].upstream_task_ids) != set(silver_ids) | set(publish[1:]):
        problems.append(
            f"{SILVER_GOLD}/dbt_build must run only after all {len(silver_ids)} Silver loads "
            "(and publish_settled)")
    if publish:
        pub, gate = by_id["publish_metadata"], by_id["publish_settled"]
        problems.extend(glue_run_problems(f"{SILVER_GOLD}/publish_metadata", pub,
                                          f"edp-{stage}-metadata-publish"))
        if (pub.input or {}).get("arguments") != {
                "--stage": stage, "--reviewer": "akshay",
                "--csv_key": "_metadata/review/metadata_review.csv"}:
            problems.append(f"{SILVER_GOLD}/publish_metadata: arguments are "
                            f"{(pub.input or {}).get('arguments')!r}")
        if set(pub.upstream_task_ids) != set(silver_ids):
            problems.append(f"{SILVER_GOLD}/publish_metadata: must run after all Silver loads")
        if set(pub.downstream_task_ids) != {"publish_settled"}:
            problems.append(f"{SILVER_GOLD}/publish_metadata: only publish_settled may follow "
                            "it (its failure must not block Gold)")
        if set(gate.upstream_task_ids) != {"publish_metadata"} or set(
                gate.downstream_task_ids) != {"dbt_build"}:
            problems.append(f"{SILVER_GOLD}/publish_settled: must sit between publish_metadata "
                            "and dbt_build")
        if gate.trigger_rule != "all_done":
            problems.append(f"{SILVER_GOLD}/publish_settled: trigger_rule is "
                            f"{gate.trigger_rule!r}, want all_done")
        if pub.pool != "default_pool":
            problems.append(f"{SILVER_GOLD}/publish_metadata: must not take a Silver pool slot")
    pools = json.loads(Path("airflow/pools.json").read_text())
    if pools.get("glue_silver", {}).get("slots") != 4 or not pools[
            "glue_silver"].get("include_deferred"):
        problems.append("airflow/pools.json: glue_silver needs 4 slots (the silver-load job's "
                        "concurrent runs), counting deferred tasks")
    for table in tables:
        task = by_id[f"silver_{table}"]
        problems.extend(glue_run_problems(f"{SILVER_GOLD}/{task.task_id}", task,
                                          f"edp-{stage}-silver-load", pool="glue_silver"))
        args = (task.input or {}).get("arguments")
        if args != {"--table": table, "--stage": stage}:
            problems.append(f"{SILVER_GOLD}/{task.task_id}: arguments are {args!r}")
    dbt = by_id["dbt_build"]
    # blue-green Gold: the script builds into the idle colour and switches the views only if all pass
    if "bash /opt/airflow/dbt/gold_build.sh" not in dbt.bash_command:
        problems.append(f"{SILVER_GOLD}/dbt_build: command does not run dbt/gold_build.sh")
    if not str((dbt.env or {}).get("DBT", "")).endswith("/dbt-venv/bin/dbt"):
        problems.append(f"{SILVER_GOLD}/dbt_build: DBT is not the dbt virtualenv's dbt")
    if (dbt.env or {}).get("EDP_STAGE") != stage:
        problems.append(f"{SILVER_GOLD}/dbt_build: EDP_STAGE is not {stage!r}")
    if not dbt.append_env:
        problems.append(f"{SILVER_GOLD}/dbt_build: append_env is off (AWS variables would be lost)")
    if embed:
        check_embed(dag, by_id, stage)
    for task in dag.tasks:  # fail closed: a failed task must skip everything after it
        want_rule = ("all_done" if task.task_id in ("publish_settled", "embed_settled",
                                                  "feature_settled", "agent_settled")
                     else "all_success")
        if task.trigger_rule != want_rule:
            problems.append(f"{SILVER_GOLD}/{task.task_id}: trigger_rule is {task.trigger_rule!r}")
        if not task.on_failure_callback:
            problems.append(f"{SILVER_GOLD}/{task.task_id}: needs a failure alert")
        if task.task_id == "dbt_build" and task.retries != 1:
            problems.append(f"{SILVER_GOLD}/dbt_build: retries must stay 1, is {task.retries}")
    if dag.catchup or dag.max_active_runs != 1:
        problems.append(f"{SILVER_GOLD}: needs catchup False and max_active_runs 1")
    # schedule: the Bronze Datasets of the Silver configs, all required, the ones the loads announce
    sources = bronze_sources()
    want_uris = sorted(f"edp://{stage}/bronze/{s}" for s in sources)
    condition = getattr(dag.timetable, "dataset_condition", None)
    if type(condition).__name__ != "DatasetAll":
        kind = type(condition).__name__
        problems.append(f"{SILVER_GOLD}: schedule must be all of the Datasets, not {kind}")
    else:
        got = sorted(d.uri for d in condition.objects)
        if got != want_uris:
            problems.append(f"{SILVER_GOLD}: scheduled on {got}, want {want_uris}")
    for dag_id, dag_ in bag.dags.items():
        outlets = sorted(o.uri for t in dag_.tasks for o in t.outlets)
        source = dag_id.removeprefix("bronze_")
        uri = f"edp://{stage}/bronze/{source}"
        want = [uri] if uri in want_uris else []
        if dag_id.startswith("bronze_") and outlets != want:
            problems.append(f"{dag_id}: outlets are {outlets}, want {want}")


def check_embed(dag, by_id, stage):
    """After dbt_build: embed_metadata, reload_search_index, embed_settled (all_done), feature_build
    and feature_settled (all_done), and the run's last task chain_done after dbt_build,
    embed_settled and feature_settled. A failed embed, reload or feature build alerts and fails
    nothing else; a failed dbt_build still fails the run (chain_done)."""
    where = f"{SILVER_GOLD}/embed_metadata"
    embed = by_id["embed_metadata"]
    problems.extend(glue_run_problems(where, embed, f"edp-{stage}-metadata-embed"))
    if (embed.input or {}).get("arguments") != {"--stage": stage}:
        problems.append(f"{where}: arguments are {(embed.input or {}).get('arguments')!r}")
    if embed.pool != "default_pool":
        problems.append(f"{where}: must not take a Silver pool slot")
    edges = {
        "embed_metadata": ({"dbt_build"}, {"reload_search_index"}),
        "reload_search_index": ({"embed_metadata"}, {"embed_settled"}),
        "embed_settled": ({"reload_search_index"}, {"chain_done"}),
        "feature_build": ({"dbt_build"}, {"feature_settled"}),
        "feature_settled": ({"feature_build"}, {"chain_done"}),
        # the masked agent tables (scripts/build_agent_views.py): after Gold, blocks nothing
        "build_agent_views": ({"dbt_build"}, {"agent_settled"}),
        "agent_settled": ({"build_agent_views"}, {"chain_done"}),
        "chain_done": (
            {"dbt_build", "embed_settled", "feature_settled", "agent_settled"}, set()),
    }
    for task_id, (up, down) in edges.items():
        task = by_id[task_id]
        if set(task.upstream_task_ids) != up or set(task.downstream_task_ids) != down:
            problems.append(f"{SILVER_GOLD}/{task_id}: upstream {sorted(task.upstream_task_ids)}, "
                            f"downstream {sorted(task.downstream_task_ids)}")
    feature = by_id["feature_build"]
    problems.extend(glue_run_problems(f"{SILVER_GOLD}/feature_build", feature,
                                      f"edp-{stage}-feature-build"))
    if (feature.input or {}).get("arguments") != {"--stage": stage}:  # no dates: default range
        problems.append(f"{SILVER_GOLD}/feature_build: arguments are "
                        f"{(feature.input or {}).get('arguments')!r}")
    if feature.pool != "default_pool":
        problems.append(f"{SILVER_GOLD}/feature_build: must not take a Silver pool slot")
    agent = by_id["build_agent_views"]
    if f"build_agent_views.py --stage {stage}" not in (agent.bash_command or ""):
        problems.append(f"{SILVER_GOLD}/build_agent_views: bash_command is {agent.bash_command!r}")
    if agent.pool != "default_pool":
        problems.append(f"{SILVER_GOLD}/build_agent_views: must not take a Silver pool slot")
    if type(by_id["reload_search_index"]).__name__ != "PythonOperator":
        problems.append(f"{SILVER_GOLD}/reload_search_index: must be a PythonOperator")
    if by_id["reload_search_index"].retries != 0:
        problems.append(f"{SILVER_GOLD}/reload_search_index: retries must be 0")


def check_refresh(stage):
    """metadata_refresh: weekly and by hand with a force_tables param; detect_changes (ShortCircuit)
    -> context -> enrich (both for only the changed tables) -> pending_review -> update_state.
    Nothing publishes, and the state is written last."""
    dag = bag.dags.get(REFRESH)
    if dag is None:
        problems.append(f"no DAG {REFRESH}")
        return
    ids = ["detect_changes", "run_context", "run_enrich", "pending_review", "update_state"]
    got = sorted(t.task_id for t in dag.tasks)
    if got != sorted(ids):
        problems.append(f"{REFRESH}: tasks are {got}, want {sorted(ids)}")
        return
    by_id = {t.task_id: t for t in dag.tasks}
    for here, there in zip(ids, ids[1:], strict=False):
        if set(by_id[here].downstream_task_ids) != {there}:
            problems.append(f"{REFRESH}/{here}: must be followed by {there} only")
    if type(by_id["detect_changes"]).__name__ != "ShortCircuitOperator":
        problems.append(f"{REFRESH}/detect_changes: must be a ShortCircuitOperator")
    for task_id, job in (("run_context", f"edp-{stage}-metadata-context"),
                         ("run_enrich", f"edp-{stage}-metadata-enrich")):
        task = by_id[task_id]
        problems.extend(glue_run_problems(f"{REFRESH}/{task_id}", task, job))
        args = (task.input or {}).get("arguments") or {}
        if set(args) != {"--stage", "--only"} or "detect_changes" not in args.get("--only", ""):
            problems.append(f"{REFRESH}/{task_id}: arguments are {args!r}; --only must come from "
                            "detect_changes")
    for task in dag.tasks:
        if "publish" in str((getattr(task, "input", None) or {}).get("job_name", "")):
            problems.append(f"{REFRESH}/{task.task_id}: must never run the publish job")
        if task.trigger_rule != "all_success" or not task.on_failure_callback:
            problems.append(f"{REFRESH}/{task.task_id}: needs all_success and a failure alert")
    if "force_tables" not in dag.params:
        problems.append(f"{REFRESH}: missing param force_tables")
    if dag.timetable.summary != "0 9 * * 1" or dag.catchup or dag.max_active_runs != 1:
        problems.append(f"{REFRESH}: must be weekly (0 9 * * 1), no catchup, one at a time")


def check_backfill(stage):
    """backfill_silver: manual, one chunk at a time in the backfill pool, then one Gold build."""
    dag = bag.dags.get(BACKFILL)
    if dag is None:
        problems.append(f"no DAG {BACKFILL}")
        return
    if dag.timetable.summary != "None" or dag.catchup:
        problems.append(f"{BACKFILL}: must be schedule=None and catchup False")
    for need in ("start_date", "end_date", "tables"):
        if need not in dag.params:
            problems.append(f"{BACKFILL}: missing param {need}")
    by_id = {t.task_id: t for t in dag.tasks}
    load, dbt = by_id.get("silver_backfill"), by_id.get("dbt_build")
    if load is None or dbt is None:
        problems.append(f"{BACKFILL}: tasks are {sorted(by_id)}, want silver_backfill, dbt_build")
        return
    kw = getattr(load, "partial_kwargs", None)  # a mapped task keeps its fixed arguments here
    if kw is None:
        problems.append(f"{BACKFILL}/silver_backfill: must be mapped (one per table and day)")
        return
    if load.pool != "backfill" or kw.get("job_name") != f"edp-{stage}-silver-load":
        job = kw.get("job_name")
        problems.append(f"{BACKFILL}/silver_backfill: pool {load.pool!r}, job {job!r}")
    if kw.get("retries", 0) < 10:  # chunks race for Glue's one run slot; see the DAG comment
        problems.append(f"{BACKFILL}/silver_backfill: retries must be at least 10")
    nightly = bag.dags[SILVER_GOLD].tasks[0].priority_weight if SILVER_GOLD in bag.dags else 1
    if load.priority_weight >= nightly:
        problems.append(f"{BACKFILL}/silver_backfill: priority_weight must be below the nightly's")
    if not kw.get("stop_job_run_on_kill"):
        problems.append(f"{BACKFILL}/silver_backfill: stop_job_run_on_kill is off")
    if "bash /opt/airflow/dbt/gold_build.sh" not in dbt.bash_command:
        problems.append(f"{BACKFILL}/dbt_build: command does not run dbt/gold_build.sh")
    if set(dbt.upstream_task_ids) != {"silver_backfill"} or dbt.trigger_rule != "all_success":
        problems.append(f"{BACKFILL}/dbt_build: must run only after all chunks passed")
    pools = json.loads(Path("airflow/pools.json").read_text())
    if pools.get("backfill", {}).get("slots") != 1:
        problems.append("airflow/pools.json: the backfill pool must have 1 slot")


def check_maintenance(stage):
    """iceberg_maintenance: one daily task that starts the maintenance job through the machine."""
    dag = bag.dags.get(MAINTENANCE)
    if dag is None:
        problems.append(f"no DAG {MAINTENANCE}")
        return
    if sorted(t.task_id for t in dag.tasks) != ["compact"]:
        problems.append(f"{MAINTENANCE}: tasks are {sorted(t.task_id for t in dag.tasks)}")
        return
    (task,) = dag.tasks
    problems.extend(glue_run_problems(f"{MAINTENANCE}/compact", task, f"edp-{stage}-maintenance"))
    if (task.input or {}).get("arguments") != {"--stage": stage}:
        got = (task.input or {}).get("arguments")
        problems.append(f"{MAINTENANCE}/compact: arguments are {got!r}")
    if task.pool != "glue_bronze":
        problems.append(f"{MAINTENANCE}/compact: pool is {task.pool!r}, want glue_bronze")
    if not task.on_failure_callback:
        problems.append(f"{MAINTENANCE}/compact: needs a failure alert")
    if dag.timetable.summary != "30 8 * * *" or dag.catchup or dag.max_active_runs != 1:
        problems.append(f"{MAINTENANCE}: must be daily at 30 8 * * *, no catchup, one at a time")


check_silver_gold(stage)
check_backfill(stage)
check_maintenance(stage)
if stage == "beta":  # the metadata jobs exist in beta only
    check_refresh(stage)

# Glue allows one run per job and still counts a finished run for a few seconds, so every Glue task
# needs a few quick retries (see the comment on the tasks).
for dag_id, dag_ in sorted(bag.dags.items()):
    for task in dag_.tasks:
        if type(task).__name__ == "GlueJobOperator" and task.retries < 3:
            problems.append(f"{dag_id}/{task.task_id}: retries is {task.retries}, need at least 3")

if problems:
    print("\n".join(f"FAIL: {p}" for p in problems))
    sys.exit(1)
print(f"OK: {len(expected)} DAGs, one per config file: {', '.join(sorted(expected))}; "
      f"plus {SILVER_GOLD}, {BACKFILL}, {MAINTENANCE} and {REFRESH}")
