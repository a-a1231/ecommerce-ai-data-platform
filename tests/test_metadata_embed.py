"""glue/metadata_embed.py with a fake S3, Glue Catalog and Bedrock: the profile text, where the
approved text is read from (Silver table, Gold colour table behind the view), what is refused as
not approved, the fingerprint skip, the write guard and the shape of profiles.jsonl."""
from __future__ import annotations

import ast
import base64
import hashlib
import io
import json
import math
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, "glue")
sys.path.insert(0, "dbt")
import gold_colour  # noqa: E402

import metadata_embed as mem  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
BUCKET = "edp-beta-silver-496744632397"
AREAS = json.loads((ROOT / "config/metadata/business_areas.json").read_text())["business_areas"]
CONFIG = {"model_id": "amazon.titan-embed-text-v2:0", "dims": 8, "normalize": True,
          "space": "cosine", "usd_per_1k_input_tokens": 0.00002}
KEY = "_metadata/embeddings/profiles.jsonl"
FIELDS = ["id", "layer", "business_area", "text", "vector", "fingerprint", "model", "dims"]


# ---------- fakes ----------
class NoSuchKey(Exception):
    pass


class Paginator:
    def __init__(self, s3):
        self.s3 = s3

    def paginate(self, Bucket, Prefix):  # noqa: N803 - boto3's names
        yield {"Contents": [{"Key": k} for k in sorted(self.s3.objects) if k.startswith(Prefix)]}


class FakeS3:
    def __init__(self, objects):
        self.objects = dict(objects)
        self.puts = []
        self.exceptions = SimpleNamespace(NoSuchKey=NoSuchKey)

    def get_object(self, Bucket, Key):  # noqa: N803
        if Key not in self.objects:
            raise NoSuchKey(Key)
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, ContentType):  # noqa: N803
        assert Bucket == BUCKET
        self.puts.append(Key)
        self.objects[Key] = Body

    def get_paginator(self, name):
        assert name == "list_objects_v2"
        return Paginator(self)


class FakeGlue:
    def __init__(self, tables):
        self.tables = tables  # (database, name) -> glue table dict
        self.calls = []

    def get_table(self, DatabaseName, Name):  # noqa: N803
        self.calls.append((DatabaseName, Name))
        if (DatabaseName, Name) not in self.tables:
            raise KeyError(Name)
        return {"Table": self.tables[(DatabaseName, Name)]}


class FakeBedrock:
    """A deterministic unit vector per text; counts the calls; can be told to misbehave."""

    def __init__(self, dims=8, norm=1.0, errors=()):
        self.dims, self.norm, self.errors = dims, norm, list(errors)
        self.requests = []

    def invoke_model(self, **request):
        if self.errors:
            raise self.errors.pop(0)
        self.requests.append(request)
        body = json.loads(request["body"])
        raw = hashlib.sha256(body["inputText"].encode()).digest()
        vector = [b + 1.0 for b in raw[:self.dims]]
        scale = self.norm / math.sqrt(sum(x * x for x in vector))
        answer = {"embedding": [x * scale for x in vector],
                  "inputTextTokenCount": len(body["inputText"].split())}
        return {"body": io.BytesIO(json.dumps(answer).encode())}


class Throttled(Exception):
    def __init__(self, code="ThrottlingException"):
        super().__init__(code)
        self.response = {"Error": {"Code": code}}


# ---------- fixtures ----------
def presto_view(database, colour, model):
    sql = f'SELECT *\nFROM\n  "{database}_{colour}"."{model}"\n'
    doc = json.dumps({"originalSql": sql, "catalog": "awsdatacatalog", "schema": database})
    return "/* Presto View: " + base64.b64encode(doc.encode()).decode() + " */"


def glue_table(description="Orders as placed.", area="Orders", columns=(("order_id", "The id."),),
               table_type="EXTERNAL_TABLE", view=None):
    return {"TableType": table_type, "Description": description, "ViewOriginalText": view,
            "Parameters": {"business_area": area} if area else {},
            "StorageDescriptor": {"Columns": [{"Name": n, "Type": "bigint", "Comment": c}
                                              for n, c in columns]}}


def catalog(colour="blue"):
    view = presto_view("edp_beta_gold", colour, "fact_orders")
    return {
        ("edp_beta_silver", "orders"): glue_table(
            "Silver orders.", "Orders", (("order_id", "Order id."), ("status", "State."))),
        ("edp_beta_gold", "fact_orders"): glue_table(None, None, (("order_id", None),),
                                                     "VIRTUAL_VIEW", view),
        (f"edp_beta_gold_{colour}", "fact_orders"): glue_table(
            "One row per order.", "Orders", (("order_id", "Order id."), ("amount", "Total."))),
        ("edp_beta_gold", "dq_daily"): glue_table("Daily checks.", "Data platform",
                                                  (("run_date", "The day."),)),
    }


def bucket(names=("edp_beta_gold.fact_orders", "edp_beta_silver.orders", "edp_beta_gold.dq_daily"),
           extra=None):
    objects = {mem.CONFIG_KEY: json.dumps(CONFIG).encode(),
               mem.AREAS_KEY: json.dumps({"business_areas": AREAS}).encode()}
    objects.update({f"_metadata/context/{n}.json": b"{}" for n in names})
    objects.update(extra or {})
    return FakeS3(objects)


def args(**over):
    base = {"stage": "beta", "silver_bucket": BUCKET, "only": [], "force": False,
            "out_prefix": mem.EMBED_PREFIX}
    base.update(over)
    return SimpleNamespace(**base)


def lines(s3):
    return [json.loads(line) for line in s3.objects[KEY].decode().splitlines()]


# ---------- the write guard ----------
@pytest.mark.parametrize("prefix", ["_metadata/embeddings/", "_metadata/embeddings/round_2/"])
def test_the_job_may_write_under_embeddings(prefix):
    assert mem.check_out_prefix(prefix) == prefix


@pytest.mark.parametrize("prefix", [
    "_metadata/drafts/", "_metadata/review/", "_metadata/context/", "_metadata/", "",
    "_metadata/embeddings", "_metadata/embeddings/../review/", "_metadata/eval/round_2/",
    "gold/_metadata/embeddings/"])
def test_the_job_refuses_any_other_prefix(prefix):
    with pytest.raises(ValueError, match="--out_prefix"):
        mem.check_out_prefix(prefix)
    with pytest.raises(SystemExit):
        mem.parse_args(["--stage", "beta", "--out_prefix", prefix])


def test_put_profiles_cannot_write_outside_the_guard():
    s3 = bucket()
    with pytest.raises(ValueError):
        mem.put_profiles(s3, BUCKET, "_metadata/review/", "x")
    assert s3.puts == []


def test_every_write_of_a_run_is_the_profiles_file():
    s3 = bucket()
    mem.run(s3, FakeGlue(catalog()), FakeBedrock(), args())
    assert s3.puts == [KEY]


# ---------- where the approved text is read from ----------
def test_a_gold_view_is_named_by_the_view_and_read_from_the_colour_table():
    glue = FakeGlue(catalog("green"))
    entry = mem.text_source(glue, "edp_beta_gold.fact_orders", "beta")
    assert entry["Description"] == "One row per order."
    assert glue.calls == [("edp_beta_gold", "fact_orders"), ("edp_beta_gold_green", "fact_orders")]
    s3 = bucket(names=("edp_beta_gold.fact_orders",))
    mem.run(s3, glue, FakeBedrock(), args())
    (record,) = lines(s3)
    assert record["id"] == "edp_beta_gold.fact_orders" and record["layer"] == "gold"
    assert record["text"].startswith("Table: edp_beta_gold.fact_orders\nLayer: gold\n")
    assert "_green" not in record["text"] and "_blue" not in record["text"]


def test_a_gold_table_that_is_not_a_view_is_read_where_it_is():
    glue = FakeGlue(catalog())
    entry = mem.text_source(glue, "edp_beta_gold.dq_daily", "beta")
    assert entry["Description"] == "Daily checks." and glue.calls == [("edp_beta_gold", "dq_daily")]


def test_a_silver_table_is_read_from_its_own_catalog_entry():
    glue = FakeGlue(catalog())
    entry = mem.text_source(glue, "edp_beta_silver.orders", "beta")
    assert entry["Description"] == "Silver orders."
    assert glue.calls == [("edp_beta_silver", "orders")]


@pytest.mark.parametrize("name", ["orders", "edp_beta_bronze.orders", "edp_gamma_silver.orders",
                                  "edp_beta_silver.nope"])
def test_a_table_outside_silver_and_gold_or_missing_is_an_error(name):
    with pytest.raises(mem.ProfileError):
        mem.text_source(FakeGlue(catalog()), name, "beta")


def test_a_view_with_no_colour_behind_it_is_an_error():
    tables = catalog()
    tables[("edp_beta_gold", "fact_orders")]["ViewOriginalText"] = "SELECT 1"
    with pytest.raises(mem.ProfileError, match="no blue or green"):
        mem.text_source(FakeGlue(tables), "edp_beta_gold.fact_orders", "beta")


@pytest.mark.parametrize("colour", ["blue", "green"])
def test_the_colour_rule_is_the_one_in_dbt_gold_colour(colour):
    for text in (presto_view("edp_beta_gold", colour, "fact_orders"), "SELECT 1", None, "",
                 f'SELECT * FROM "edp_beta_gold_{colour}"."x"'):
        assert (mem.view_colour(text, "edp_beta_gold") or "none") == (
            gold_colour.live_colour_from_view(text, "edp_beta_gold"))


# ---------- approved text only ----------
def test_a_table_with_missing_text_is_not_approved():
    entry = glue_table("", "Nonsense area", (("a", "Ok."), ("b", ""), ("c", None)))
    with pytest.raises(mem.ProfileError) as err:
        mem.approved_parts(entry, "edp_beta_silver.t", AREAS)
    message = str(err.value)
    assert "table description" in message and "'Nonsense area'" in message
    assert "comment of column b" in message and "comment of column c" in message
    assert "comment of column a" not in message
    with pytest.raises(mem.ProfileError, match="business_area"):
        mem.approved_parts(glue_table(area=None), "edp_beta_silver.t", AREAS)
    with pytest.raises(mem.ProfileError, match="columns"):
        mem.approved_parts(glue_table(columns=()), "edp_beta_silver.t", AREAS)


def test_the_profile_is_name_layer_area_description_and_every_column_comment_only():
    parts = mem.approved_parts(glue_table("A  table\nover two lines.", "Orders",
                                          (("order_id", "The   id."), ("status", "State."))),
                               "edp_beta_silver.orders", AREAS)
    assert mem.profile_text("edp_beta_silver.orders", "silver", parts) == (
        "Table: edp_beta_silver.orders\nLayer: silver\nBusiness area: Orders\n"
        "Description: A table over two lines.\nColumns:\n- order_id: The id.\n- status: State.")


def test_the_profile_carries_no_types_and_no_catalog_parameters():
    s3 = bucket(names=("edp_beta_silver.orders",))
    tables = catalog()
    tables[("edp_beta_silver", "orders")]["Parameters"].update(
        {"pii.order_id": "customer_id", "metadata_location": "s3://x/metadata.json"})
    mem.run(s3, FakeGlue(tables), FakeBedrock(), args())
    (record,) = lines(s3)
    for leaked in ("bigint", "pii", "s3://", "metadata_location"):
        assert leaked not in record["text"]


# ---------- the model call ----------
def test_embed_sends_the_configured_model_dims_and_normalize():
    bedrock = FakeBedrock()
    vector, tokens = mem.embed(bedrock, CONFIG, "orders table")
    (request,) = bedrock.requests
    assert request["modelId"] == "amazon.titan-embed-text-v2:0"
    assert json.loads(request["body"]) == {"inputText": "orders table", "dimensions": 8,
                                           "normalize": True}
    assert len(vector) == 8 and tokens == 2


def test_a_vector_of_the_wrong_length_or_not_normalized_is_refused():
    with pytest.raises(mem.ProfileError, match="not 16"):
        mem.embed(FakeBedrock(dims=8), {**CONFIG, "dims": 16}, "x")
    with pytest.raises(mem.ProfileError, match="not normalized"):
        mem.embed(FakeBedrock(norm=3.0), CONFIG, "x")
    mem.embed(FakeBedrock(norm=3.0), {**CONFIG, "normalize": False}, "x")  # not asked for


def test_a_throttled_call_is_tried_again_after_a_wait_and_another_error_is_not():
    waits = []
    bedrock = FakeBedrock(errors=[Throttled(), Throttled()])
    vector, _ = mem.embed(bedrock, CONFIG, "x", sleep=waits.append)
    assert len(vector) == 8 and waits == [2, 4]
    denied = FakeBedrock(errors=[Throttled("AccessDeniedException"), Throttled()])
    with pytest.raises(Throttled):  # another error code: raised at once, not tried again
        mem.embed(denied, CONFIG, "x", sleep=waits.append)
    assert len(denied.errors) == 1 and waits == [2, 4]
    always = FakeBedrock(errors=[Throttled()] * 10)
    with pytest.raises(Throttled):
        mem.embed(always, CONFIG, "x", sleep=lambda s: None)
    assert len(always.errors) == 10 - mem.CALL_TRIES


def test_the_fingerprint_follows_the_text_the_model_the_dims_and_normalize():
    base = mem.fingerprint("a", CONFIG)
    assert base == mem.fingerprint("a", dict(CONFIG)) and len(base) == 64
    assert base != mem.fingerprint("b", CONFIG)
    assert base != mem.fingerprint("a", {**CONFIG, "dims": 512})
    assert base != mem.fingerprint("a", {**CONFIG, "normalize": False})
    assert base != mem.fingerprint("a", {**CONFIG, "model_id": "amazon.titan-embed-text-v1"})
    assert base == mem.fingerprint("a", {**CONFIG, "usd_per_1k_input_tokens": 1})  # price: no


# ---------- the run ----------
def test_a_first_run_writes_one_line_per_table_in_the_agreed_shape():
    s3, bedrock = bucket(), FakeBedrock()
    summary = mem.run(s3, FakeGlue(catalog()), bedrock, args())
    assert summary["embedded"] == ["edp_beta_gold.dq_daily", "edp_beta_gold.fact_orders",
                                   "edp_beta_silver.orders"]
    assert summary["skipped"] == [] and summary["errors"] == {} and summary["lines"] == 3
    assert summary["written"] == f"s3://{BUCKET}/{KEY}" and len(bedrock.requests) == 3
    records = lines(s3)
    assert [r["id"] for r in records] == sorted(r["id"] for r in records)
    for record in records:
        assert list(record) == FIELDS
        assert len(record["vector"]) == record["dims"] == 8
        assert record["model"] == "amazon.titan-embed-text-v2:0"
        assert record["fingerprint"] == mem.fingerprint(record["text"], CONFIG)
        assert record["layer"] in ("silver", "gold")
    by_id = {r["id"]: r for r in records}
    assert by_id["edp_beta_gold.dq_daily"]["business_area"] == "Data platform"
    assert summary["input_tokens"] > 0 and summary["cost_usd"] > 0


def test_a_second_run_embeds_nothing_and_writes_nothing():
    s3, glue = bucket(), FakeGlue(catalog())
    mem.run(s3, glue, FakeBedrock(), args())
    s3.puts.clear()
    bedrock = FakeBedrock()
    summary = mem.run(s3, glue, bedrock, args())
    assert summary["embedded"] == [] and len(summary["skipped"]) == 3
    assert bedrock.requests == [] and s3.puts == [] and summary["written"] is None
    assert summary["cost_usd"] == 0


def test_only_the_table_whose_text_changed_is_embedded_again():
    s3, tables = bucket(), catalog()
    mem.run(s3, FakeGlue(tables), FakeBedrock(), args())
    before = {r["id"]: r for r in lines(s3)}
    tables[("edp_beta_silver", "orders")]["Description"] = "Silver orders, reworded."
    bedrock = FakeBedrock()
    summary = mem.run(s3, FakeGlue(tables), bedrock, args())
    assert summary["embedded"] == ["edp_beta_silver.orders"] and len(bedrock.requests) == 1
    after = {r["id"]: r for r in lines(s3)}
    assert after["edp_beta_silver.orders"]["fingerprint"] != before["edp_beta_silver.orders"][
        "fingerprint"]
    assert after["edp_beta_gold.fact_orders"] == before["edp_beta_gold.fact_orders"]


def test_a_gold_colour_switch_with_the_same_text_embeds_nothing():
    s3 = bucket()
    mem.run(s3, FakeGlue(catalog("blue")), FakeBedrock(), args())
    bedrock = FakeBedrock()
    summary = mem.run(s3, FakeGlue(catalog("green")), bedrock, args())
    assert summary["embedded"] == [] and bedrock.requests == []


def test_force_embeds_every_table_again_and_a_new_model_does_too():
    s3, glue = bucket(), FakeGlue(catalog())
    mem.run(s3, glue, FakeBedrock(), args())
    forced = mem.run(s3, glue, FakeBedrock(), args(force=True))
    assert len(forced["embedded"]) == 3 and forced["written"] is None  # same vectors, same file
    s3.objects[mem.CONFIG_KEY] = json.dumps({**CONFIG, "dims": 4}).encode()
    changed = mem.run(s3, glue, FakeBedrock(dims=4), args())
    assert len(changed["embedded"]) == 3 and all(r["dims"] == 4 for r in lines(s3))


def test_a_table_without_approved_text_is_listed_keeps_its_old_line_and_the_rest_is_written():
    s3, tables = bucket(), catalog()
    mem.run(s3, FakeGlue(tables), FakeBedrock(), args())
    old = {r["id"]: r for r in lines(s3)}
    tables[("edp_beta_silver", "orders")]["Description"] = ""  # a Silver load wiped it
    tables[("edp_beta_gold_blue", "fact_orders")]["Description"] = "Changed."
    summary = mem.run(s3, FakeGlue(tables), FakeBedrock(), args())
    assert list(summary["errors"]) == ["edp_beta_silver.orders"]
    assert "table description" in summary["errors"]["edp_beta_silver.orders"]
    assert summary["embedded"] == ["edp_beta_gold.fact_orders"]
    new = {r["id"]: r for r in lines(s3)}
    assert new["edp_beta_silver.orders"] == old["edp_beta_silver.orders"]  # kept, not blanked
    assert new["edp_beta_gold.fact_orders"]["text"] != old["edp_beta_gold.fact_orders"]["text"]


def test_a_failing_embedding_call_is_that_tables_error_only():
    s3 = bucket()
    summary = mem.run(s3, FakeGlue(catalog()), FakeBedrock(norm=3.0), args())
    assert len(summary["errors"]) == 3 and summary["embedded"] == []
    assert KEY not in s3.objects  # nothing good, nothing written


def test_a_table_that_lost_its_context_file_leaves_the_file_but_only_without_only():
    s3, glue = bucket(), FakeGlue(catalog())
    mem.run(s3, glue, FakeBedrock(), args())
    del s3.objects["_metadata/context/edp_beta_gold.dq_daily.json"]
    kept = mem.run(s3, glue, FakeBedrock(), args(only=["edp_beta_silver.orders"]))
    assert kept["removed"] == [] and len(lines(s3)) == 3
    gone = mem.run(s3, glue, FakeBedrock(), args())
    assert gone["removed"] == ["edp_beta_gold.dq_daily"] and len(lines(s3)) == 2


def test_only_limits_the_tables_and_an_unknown_name_stops_the_run():
    s3 = bucket()
    summary = mem.run(s3, FakeGlue(catalog()), FakeBedrock(), args(only=["edp_beta_silver.orders"]))
    assert summary["embedded"] == ["edp_beta_silver.orders"] and len(lines(s3)) == 1
    with pytest.raises(SystemExit, match="no context file"):
        mem.run(s3, FakeGlue(catalog()), FakeBedrock(), args(only=["edp_beta_silver.nope"]))


def test_the_context_listing_ignores_folders_and_other_files():
    s3 = bucket(names=("edp_beta_silver.orders",), extra={
        "_metadata/context/notes.txt": b"", "_metadata/context/sub/edp_beta_silver.x.json": b"{}"})
    assert mem.list_contexts(s3, BUCKET) == ["edp_beta_silver.orders"]


# ---------- the files ----------
def test_the_embedding_config_file_is_titan_v2_1024_cosine_normalized():
    config = json.loads((ROOT / "config/metadata/embedding.json").read_text())
    assert config["model_id"] == "amazon.titan-embed-text-v2:0" and config["dims"] == 1024
    assert config["space"] == "cosine" and config["normalize"] is True
    assert 0 < config["usd_per_1k_input_tokens"] < 0.001


def test_the_script_is_python_39_and_uses_only_the_standard_library_and_boto3():
    tree = ast.parse((ROOT / "glue/metadata_embed.py").read_text(), feature_version=(3, 9))
    imported = {n.names[0].name.split(".")[0] for n in ast.walk(tree) if isinstance(n, ast.Import)}
    imported |= {n.module.split(".")[0] for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
    assert imported <= {"__future__", "argparse", "base64", "hashlib", "json", "math", "re", "sys",
                        "time", "boto3", "botocore"}


def test_the_script_only_reads_the_catalog_and_calls_only_the_titan_model():
    text = (ROOT / "glue/metadata_embed.py").read_text()
    for forbidden in ("update_table", "create_table", "delete_table", "batch_", "converse"):
        assert forbidden not in text
    assert text.count("get_table(") == 2 and "invoke_model(**request)" in text
