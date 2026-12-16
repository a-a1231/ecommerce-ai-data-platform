"""The metadata refresh DAG and the embed/reload tasks of silver_gold: the plain-Python helpers in
airflow/dags/edp_metadata.py with fake S3, Glue and OpenSearch (no AWS), and the DAG files read as
text (Airflow is not installed here; CI's dag-check imports the DAGs for real)."""
from __future__ import annotations

import csv
import io
import json
import re
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "airflow" / "dags"))
import edp_alerts  # noqa: E402
import edp_metadata as em  # noqa: E402

REFRESH = (ROOT / "airflow/dags/metadata_refresh.py").read_text()
SILVER_GOLD = (ROOT / "airflow/dags/silver_gold_dag.py").read_text()
BUCKET = em.silver_bucket("beta")
S, G = "edp_beta_silver.", "edp_beta_gold."


# ---------- fakes ----------
class NoSuchKey(Exception):
    pass


class FakeS3:
    def __init__(self, objects=None):
        self.objects = dict(objects or {})
        self.puts = []
        self.exceptions = SimpleNamespace(NoSuchKey=NoSuchKey)

    def get_object(self, Bucket, Key):  # noqa: N803 - boto3's names
        if Key not in self.objects:
            raise NoSuchKey(Key)
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, **kwargs):  # noqa: N803
        self.puts.append(Key)
        self.objects[Key] = Body


class FakeGlue:
    """get_table for plain tables: {database.table: [(column, type), ...]}."""

    def __init__(self, tables):
        self.tables = tables

    def get_table(self, DatabaseName, Name):  # noqa: N803
        columns = self.tables[f"{DatabaseName}.{Name}"]
        return {"Table": {"Name": Name, "TableType": "EXTERNAL_TABLE", "StorageDescriptor": {
            "Columns": [{"Name": n, "Type": t, "Comment": "some text"} for n, t in columns]}}}


ORDERS = [("order_id", "bigint"), ("status", "string")]
PRODUCTS = [("product_id", "bigint"), ("name", "string")]


def entries(**tables):
    return {name: em.schema_entry(FakeGlue({name: cols}).get_table(*name.split("."))["Table"])
            for name, cols in tables.items()}


def state_of(current):
    return em.baseline(current)


@pytest.fixture
def glue():
    return FakeGlue({S + "orders": ORDERS, S + "products": PRODUCTS})


TABLES = [S + "orders", S + "products"]


# ---------- what is a change ----------
def test_the_hash_covers_names_and_types_only():
    base = {"StorageDescriptor": {"Columns": [{"Name": "a", "Type": "int", "Comment": "x"}]}}
    reworded = {"StorageDescriptor": {"Columns": [{"Name": "a", "Type": "int", "Comment": "y"}]},
                "Description": "wiped by a Silver load"}
    retyped = {"StorageDescriptor": {"Columns": [{"Name": "a", "Type": "bigint"}]}}
    renamed = {"StorageDescriptor": {"Columns": [{"Name": "b", "Type": "int"}]}}
    assert em.schema_entry(base)["hash"] == em.schema_entry(reworded)["hash"]
    assert em.schema_entry(base)["hash"] != em.schema_entry(retyped)["hash"]
    assert em.schema_entry(base)["hash"] != em.schema_entry(renamed)["hash"]
    parted = {**base, "PartitionKeys": [{"Name": "d", "Type": "date"}]}
    assert em.schema_entry(parted)["columns"] == [["a", "int"], ["d", "date"]]


def test_new_changed_and_forced_tables_go_on_unchanged_ones_do_not():
    old = entries(**{S + "orders": ORDERS, S + "products": PRODUCTS})
    now = entries(**{S + "orders": ORDERS + [("promo", "string")],
                     S + "products": PRODUCTS, S + "payments": [("payment_id", "bigint")]})
    plan = em.plan_changes(now, state_of(old), [])
    assert plan == {S + "orders": {"reason": "changed", "columns": ["promo"]},
                    S + "payments": {"reason": "new", "columns": None}}
    forced = em.plan_changes(now, state_of(old), [S + "products"])
    assert forced[S + "products"] == {"reason": "forced", "columns": None}
    assert em.plan_changes(old, state_of(old), []) == {}


def test_a_retyped_column_counts_as_changed_a_dropped_one_leaves_no_rows():
    old = entries(**{S + "orders": ORDERS})
    now = entries(**{S + "orders": [("order_id", "string")]})  # retyped; status dropped
    assert em.plan_changes(now, state_of(old), []) == {
        S + "orders": {"reason": "changed", "columns": ["order_id"]}}


def test_force_tables_must_name_real_tables():
    with pytest.raises(em.RefreshError, match="unknown tables: edp_beta_silver.nope"):
        em.plan_changes(entries(**{S + "orders": ORDERS}), None, [S + "nope"])


# ---------- detect_changes: nothing changed stops the DAG, $0 ----------
def test_nothing_changed_means_an_empty_plan_and_no_write(glue):
    s3 = FakeS3()
    em.write_state(s3, BUCKET, state_of(em.current_schemas(glue, TABLES, "beta")))
    s3.puts.clear()
    logged = []
    assert em.detect(s3, glue, TABLES, [], "beta", log=logged.append) == {}
    assert s3.puts == []  # no state change, no sheet, nothing
    assert "no table is new or changed" in logged
    assert "ShortCircuitOperator(task_id=\"detect_changes\"" in REFRESH
    assert "if not plan:\n        return False" in REFRESH  # False skips every task after it


def test_the_first_run_writes_a_baseline_and_sends_nothing_to_the_model(glue):
    s3 = FakeS3()
    assert em.detect(s3, glue, TABLES, [], "beta", log=lambda _: None) == {}
    assert s3.puts == [em.STATE_KEY]
    saved = json.loads(s3.objects[em.STATE_KEY])
    assert sorted(saved["tables"]) == TABLES and saved["updated_at"]
    # forced tables still go on, even on the first run
    assert list(em.detect(FakeS3(), glue, TABLES, [S + "orders"], "beta",
                          log=lambda _: None)) == [S + "orders"]


def test_a_gold_view_is_read_through_its_live_colour_table():
    view_sql = "select * from edp_beta_gold_green.fact_orders"
    glue = SimpleNamespace(get_table=lambda DatabaseName, Name: {"Table": (  # noqa: N803
        {"TableType": "VIRTUAL_VIEW", "ViewOriginalText": view_sql}
        if DatabaseName == "edp_beta_gold" else
        {"StorageDescriptor": {"Columns": [{"Name": "order_id", "Type": "bigint"}]}})})
    got = em.current_schemas(glue, [G + "fact_orders"], "beta")
    assert got[G + "fact_orders"]["columns"] == [["order_id", "bigint"]]


def test_the_tables_are_the_silver_configs_and_the_dbt_models():
    names = em.table_names(["customers"], ["fact_orders"], "beta")
    assert names == [S + "customers", G + "fact_orders"]
    assert len(em.gold_models(ROOT / "dbt" / "models")) == 14


# ---------- only the changed tables ----------
def test_both_jobs_get_only_the_planned_tables():
    plan = {S + "orders": {"reason": "new", "columns": None},
            G + "dim_date": {"reason": "forced", "columns": None}}
    assert em.only_arg(plan) == f"{G}dim_date,{S}orders"
    assert REFRESH.count('"--only": ONLY') == 2
    assert "key='only'" in REFRESH and "only_arg(plan)" in REFRESH
    assert 'glue_run("run_context", CONTEXT_JOB' in REFRESH
    assert 'glue_run("run_enrich", ENRICH_JOB' in REFRESH


def test_the_context_enrich_and_embed_jobs_already_take_only_and_default_to_all():
    for job in ("context", "enrich", "embed"):
        text = (ROOT / f"glue/metadata_{job}.py").read_text()
        assert 'add_argument("--only", default=""' in text, job  # empty = every table, as before


# ---------- the pending sheet: only the new or changed rows, never the drafts ----------
def draft(table, columns):
    return {"table": table, "table_description": "A table that holds many orders.",
            "business_area": "Orders",
            "columns": [{"name": c, "description": f"The {c} of the order row.", "pii": "no",
                         "pii_kind": ""} for c in columns]}


def drafts_in(s3, *drafts):
    for d in drafts:
        s3.objects[f"{em.DRAFTS_PREFIX}{d['table']}.json"] = json.dumps(d).encode()


def test_the_pending_sheet_has_the_rows_of_the_planned_tables_and_columns_only():
    s3 = FakeS3()
    drafts_in(s3, draft(S + "orders", ["order_id", "status", "promo"]),
              draft(S + "payments", ["payment_id", "amount"]),
              draft(S + "products", ["product_id"]))  # not planned
    plan = {S + "orders": {"reason": "changed", "columns": ["promo"]},
            S + "payments": {"reason": "new", "columns": None}}
    key, count = em.build_pending_sheet(s3, BUCKET, plan, "2026-12-21")
    assert key == "_metadata/review/pending/2026-12-21.csv" and count == 5
    rows = list(csv.DictReader(io.StringIO(s3.objects[key].decode())))
    assert {(r["table"], r["column"]) for r in rows} == {
        (S + "orders", ""), (S + "orders", "promo"),
        (S + "payments", ""), (S + "payments", "payment_id"), (S + "payments", "amount")}
    assert all(r["decision"] == "" for r in rows)  # nobody has approved anything


def test_the_job_writes_only_the_pending_sheet_and_never_publishes():
    s3 = FakeS3()
    drafts_in(s3, draft(S + "orders", ["order_id"]))
    em.build_pending_sheet(s3, BUCKET, {S + "orders": {"reason": "new", "columns": None}}, "d")
    assert s3.puts == ["_metadata/review/pending/d.csv"]  # not the drafts, not the review sheet
    # no publish task or job, no Glue write, no review table in the DAG
    for text in (REFRESH, (ROOT / "airflow/dags/edp_metadata.py").read_text()):
        code = re.sub(r'"""[\s\S]*?"""|#.*', "", text)
        assert "metadata-publish" not in code and "PUBLISH" not in code
        assert "update_table" not in code and "review_decisions" not in code
    assert 'job_name' not in REFRESH


def test_a_table_without_a_draft_stops_the_run_before_the_state_changes():
    s3 = FakeS3()
    drafts_in(s3, draft(S + "orders", ["order_id"]))
    plan = {S + "orders": {"reason": "new", "columns": None},
            S + "payments": {"reason": "new", "columns": None}}
    with pytest.raises(em.RefreshError, match="no draft for edp_beta_silver.payments"):
        em.build_pending_sheet(s3, BUCKET, plan, "d")
    assert s3.puts == []


def test_the_alert_says_how_many_rows_wait_and_raises_when_it_cannot_be_sent():
    sent = []
    client = SimpleNamespace(publish=lambda **kw: sent.append(kw))
    edp_alerts.notify_review(7, "_metadata/review/pending/d.csv", [S + "orders"], client=client)
    assert "7 metadata row(s) wait for review" in sent[0]["Subject"]
    assert "pending/d.csv" in sent[0]["Message"] and "Nothing is published" in sent[0]["Message"]

    def broken(**_):
        raise RuntimeError("sns down")
    with pytest.raises(RuntimeError):  # so update_state does not run
        edp_alerts.notify_review(7, "k", [S + "orders"], client=SimpleNamespace(publish=broken))


# ---------- the state moves last ----------
def test_the_state_is_updated_after_the_sheet_and_the_alert_and_keeps_other_tables(glue):
    assert "run_context >> run_enrich >> review >> save_state" in REFRESH
    s3 = FakeS3()
    old = em.current_schemas(glue, TABLES, "beta")
    em.write_state(s3, BUCKET, state_of(old))
    glue.tables[S + "orders"] = ORDERS + [("promo", "string")]  # the table changed meanwhile
    plan = {S + "orders": {"reason": "changed", "columns": ["promo"]}}
    em.finish(s3, glue, plan, "beta")
    saved = json.loads(s3.objects[em.STATE_KEY])["tables"]
    assert saved[S + "orders"]["columns"][-1] == ["promo", "string"]
    assert saved[S + "products"] == old[S + "products"]  # untouched


def test_update_state_without_a_state_file_fails(glue):
    with pytest.raises(em.RefreshError, match="state file is gone"):
        em.finish(FakeS3(), glue, {S + "orders": {"reason": "new", "columns": None}}, "beta")


def test_the_dag_is_weekly_manual_and_takes_force_tables():
    assert 'dag_id="metadata_refresh"' in REFRESH and 'SCHEDULE = "0 9 * * 1"' in REFRESH
    assert '"force_tables": Param([]' in REFRESH and "catchup=False" in REFRESH
    assert "max_active_runs=1" in REFRESH and "notify_failure" in REFRESH
    assert "from edp_glue_run import glue_run" in REFRESH  # the non-deferrable pattern of PR #54
    assert "deferrable" not in re.sub(r'"""[\s\S]*?"""', "", REFRESH)


# ---------- silver_gold: embed after dbt_build, reload after embed, neither blocks ----------
def test_silver_gold_embeds_after_dbt_and_reloads_the_index_after_embed():
    assert 'EMBED_JOB = f"edp-{STAGE}-metadata-embed"' in SILVER_GOLD
    assert 'glue_run("embed_metadata", EMBED_JOB, EMBED_ARGS)' in SILVER_GOLD
    assert "dbt_build >> embed >> reload_index >> embed_settled" in SILVER_GOLD
    assert "loads >> publish >> publish_settled >> dbt_build" in SILVER_GOLD  # so: after publish
    assert 'task_id="reload_search_index"' in SILVER_GOLD and "retries=0" in SILVER_GOLD
    start = SILVER_GOLD.index("embed = glue_run")
    embed_call = SILVER_GOLD[start:SILVER_GOLD.index("reload_index", start)]
    assert "pool=" not in embed_call  # no Silver pool slot


def test_a_failed_embed_or_reload_fails_nothing_but_a_failed_dbt_build_still_does():
    assert 'task_id="embed_settled", trigger_rule=TriggerRule.ALL_DONE' in SILVER_GOLD
    assert "[dbt_build, embed_settled, feature_settled] >> chain_done" in SILVER_GOLD
    # the only all_done gates; dbt_build itself keeps the default rule
    assert SILVER_GOLD.count("trigger_rule=") == 3
    check = (ROOT / "ci/check_dags.py").read_text()
    for need in ("embed_settled", "chain_done", "reload_search_index",
                 "check_embed(dag, by_id, stage)"):
        assert need in check


def test_the_image_mounts_what_the_dags_import():
    compose = (ROOT / "airflow/docker-compose.yaml").read_text()
    for mount in ("../glue:/opt/airflow/repo/glue:ro", "../scripts:/opt/airflow/repo/scripts:ro",
                  "../config/metadata:/opt/airflow/repo/config/metadata:ro",
                  "EDP_REPO_DIR: /opt/airflow/repo"):
        assert mount in compose


# ---------- reload_search_index ----------
class NotFound(Exception):
    response = {"Error": {"Code": "ResourceNotFoundException"}}


class FakeOpenSearch:
    def __init__(self, status=None, error=None):
        self.status, self.error = status, error

    def describe_domain(self, DomainName):  # noqa: N803
        if self.error:
            raise self.error
        return {"DomainStatus": self.status}


@pytest.fixture
def search_index():
    return em.repo_module("scripts", "search_index")


def test_no_search_domain_is_logged_and_succeeds(search_index):
    logged = []
    result = em.reload_search_index("beta", opensearch=FakeOpenSearch(error=NotFound()),
                                    s3=FakeS3(), log=logged.append)
    assert result == "no domain" and logged == ["no domain"]


def test_a_domain_being_deleted_counts_as_no_domain(search_index):
    status = {"Deleted": True}
    assert em.reload_search_index("beta", opensearch=FakeOpenSearch(status),
                                  s3=FakeS3(), log=lambda _: None) == "no domain"


def test_another_error_fails_the_task(search_index):
    class Denied(Exception):
        response = {"Error": {"Code": "AccessDeniedException"}}
    with pytest.raises(search_index.SearchError, match="AccessDeniedException"):
        em.reload_search_index("beta", opensearch=FakeOpenSearch(error=Denied()), s3=FakeS3(),
                               log=lambda _: None)


def test_with_a_domain_it_loads_the_profiles_and_creates_a_missing_index_first(
        search_index, monkeypatch):
    calls = []

    class FakeClient:
        def __init__(self, endpoint, credentials):
            calls.append(("client", endpoint))

        def request(self, method, path, *a, **kw):
            calls.append((method, path))
            return (404, {}) if self.missing else (200, {})
        missing = True

    monkeypatch.setattr(search_index, "Client", FakeClient)
    monkeypatch.setattr(search_index, "cmd_create",
                        lambda c, cfg: calls.append("create") or ["made"])
    monkeypatch.setattr(search_index, "cmd_load",
                        lambda c, s3, cfg, bucket: calls.append(("load", bucket)) or ["loaded 21"])
    creds = SimpleNamespace(get_frozen_credentials=lambda: object())
    domain = FakeOpenSearch({"Endpoint": "search-x.us-east-1.es.amazonaws.com"})
    result = em.reload_search_index("beta", opensearch=domain, s3=FakeS3(), credentials=creds,
                                    log=lambda _: None)
    assert result == "loaded 21"
    assert calls[1:] == [("HEAD", "/table_profiles"), "create", ("load", BUCKET)]
    calls.clear()
    FakeClient.missing = False  # the index exists: load only
    em.reload_search_index("beta", opensearch=domain, s3=FakeS3(), credentials=creds,
                           log=lambda _: None)
    assert "create" not in calls and ("load", BUCKET) in calls


def test_no_task_variable_in_the_dag_file_hides_an_imported_helper():
    """A bug found by the first real run: `detect = ShortCircuitOperator(...)` inside the DAG block
    replaced the imported function detect(), so the task called an operator."""
    import ast
    tree = ast.parse(REFRESH)
    imported = {a.asname or a.name for n in ast.walk(tree)
                if isinstance(n, (ast.Import, ast.ImportFrom)) for a in n.names}
    functions = {n.name for n in tree.body if isinstance(n, ast.FunctionDef)}
    assigned = {t.id for n in ast.walk(tree) if isinstance(n, ast.Assign)
                for t in n.targets if isinstance(t, ast.Name)}
    assert not (assigned & (imported | functions))


def test_silver_gold_builds_the_features_after_dbt_without_blocking_anything():
    assert 'glue_run("feature_build", FEATURES_JOB, FEATURES_ARGS)' in SILVER_GOLD
    assert 'FEATURES_ARGS = {"--stage": STAGE}' in SILVER_GOLD  # no dates: the default range
    assert "dbt_build >> features >> ingest >> feature_settled" in SILVER_GOLD
    assert 'task_id="feature_settled", trigger_rule=TriggerRule.ALL_DONE' in SILVER_GOLD
    assert "features >> embed" not in SILVER_GOLD and "embed >> features" not in SILVER_GOLD
    start = SILVER_GOLD.index("features = glue_run")
    assert "pool=" not in SILVER_GOLD[start:SILVER_GOLD.index("feature_settled", start)]


def test_silver_gold_sends_the_new_feature_days_after_the_build_and_never_blocks():
    assert 'glue_run("feature_ingest", INGEST_JOB, INGEST_ARGS)' in SILVER_GOLD
    assert 'INGEST_JOB = f"edp-{STAGE}-feature-ingest"' in SILVER_GOLD
    assert 'INGEST_ARGS = {"--stage": STAGE}' in SILVER_GOLD  # no dates: the watermark decides
    start = SILVER_GOLD.index("ingest = glue_run")
    assert "pool=" not in SILVER_GOLD[start:SILVER_GOLD.index("feature_settled", start)]
    assert SILVER_GOLD.count("trigger_rule=") == 3  # ingest has no gate of its own
