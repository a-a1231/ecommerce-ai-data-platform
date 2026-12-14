"""glue/metadata_enrich.py with a fake S3 and a fake Bedrock client: the fact sheet, the checks on
the model's answer, the retry, the rejected folder and the skip of unchanged tables."""
from __future__ import annotations

import ast
import copy
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, "glue")
import metadata_enrich as me  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
CONFIG = json.loads((ROOT / "config/metadata/business_areas.json").read_text())
PRICE = json.loads((ROOT / "config/metadata/nova_pro_price.json").read_text())
TEMPLATE = (ROOT / "prompts/enrich_v1.txt").read_text()
CONTEXT = json.loads((ROOT / "tests/fixtures/context_silver_orders.json").read_text())
BUCKET = "edp-beta-silver-496744632397"
AREAS, KINDS = CONFIG["business_areas"], CONFIG["pii_kinds"]


# ---------- fakes ----------
class NoSuchKey(Exception):
    pass


class FakeS3:
    """An in-memory bucket with the few calls the job makes."""

    def __init__(self, objects):
        self.objects = dict(objects)
        self.puts = []
        self.exceptions = SimpleNamespace(NoSuchKey=NoSuchKey)

    def get_object(self, Bucket, Key):  # noqa: N803 - boto3's names
        if Key not in self.objects:
            raise NoSuchKey(Key)
        body = self.objects[Key]
        return {"Body": SimpleNamespace(read=lambda: body.encode())}

    def put_object(self, Bucket, Key, Body, ContentType):  # noqa: N803
        self.puts.append(Key)
        self.objects[Key] = Body.decode()

    def get_paginator(self, name):
        assert name == "list_objects_v2"
        return SimpleNamespace(paginate=lambda Bucket, Prefix: [{"Contents": [
            {"Key": k} for k in sorted(self.objects) if k.startswith(Prefix)]}])


class FakeBedrock:
    """Answers in order; an item that is an Exception is raised. Records every call."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.calls = []

    def converse(self, modelId, messages, inferenceConfig):  # noqa: N803
        self.calls.append({"modelId": modelId, "messages": copy.deepcopy(messages),
                           "inferenceConfig": inferenceConfig})
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        text = answer if isinstance(answer, str) else json.dumps(answer)
        return {"output": {"message": {"content": [{"text": text}]}},
                "usage": {"inputTokens": 2000, "outputTokens": 500}}


def good_answer(context=CONTEXT, **changes):
    answer = {
        "table_description": "One row per customer order. Used for sales and order reporting.",
        "business_area": "Orders",
        "columns": [
            {"name": c["name"], "description": f"The {c['name']} of the order.",
             "pii": "yes" if c["name"] == "customer_id" else "no",
             "pii_kind": "customer_id" if c["name"] == "customer_id" else None}
            for c in context["columns"]
        ],
    }
    answer.update(changes)
    return answer


def bucket_with(*contexts):
    objects = {
        me.PROMPT_KEY.format(version="v1"): TEMPLATE,
        me.AREAS_KEY: json.dumps(CONFIG),
        me.PRICE_KEY: json.dumps(PRICE),
    }
    for ctx in contexts:
        objects[f"{me.CONTEXT_PREFIX}{ctx['table']}.json"] = json.dumps(ctx)
    return FakeS3(objects)


def other_context(name="customers", database="edp_beta_silver", layer="silver"):
    ctx = copy.deepcopy(CONTEXT)
    ctx.update(table=f"{database}.{name}", database=database, name=name, layer=layer)
    return ctx


def args(**kw):
    return SimpleNamespace(silver_bucket=BUCKET, prompt_version="v1", only=[], **kw)


def stored(s3, key):
    return json.loads(s3.objects[key])


# ---------- the fact sheet ----------
def test_the_fact_sheet_has_the_statistics_but_no_value_counts():
    sheet = me.fact_sheet(CONTEXT)
    assert '"count"' not in json.dumps(sheet)  # the common values come without their counts
    assert sheet["row_count"] == 60
    stats = {c["name"]: c["stats"] for c in sheet["columns"]}
    assert stats["discount_amount"] == {"empty_pct": 20.0, "distinct": 1, "min": 1.0, "max": 1.0}
    assert stats["order_id"]["min"] == 1.0 and stats["order_id"]["max"] == 60.0
    assert stats["order_ts"]["min"] == "2026-11-01T10:00:00"  # dates too
    assert stats["status"] == {"empty_pct": 0.0, "distinct": 4}  # a string has no min or max
    assert stats["customer_id"]["distinct"] > 55  # close to row_count: a unique id
    status = next(c for c in sheet["columns"] if c["name"] == "status")
    assert status["common_values"] == ["cancelled", "complete", "open", "refunded"]
    assert status["description"] == "open, complete, cancelled, refunded."
    by_name = {c["name"]: c for c in sheet["columns"]}
    assert by_name["customer_id"]["common_values"] == []  # nothing was listed for it
    assert by_name["order_id"]["tests"] == [{"name": "unique", "args": {}}]
    assert sheet["lineage"]["upstream"] == ["edp_beta_bronze.orders"]


def test_min_and_max_of_a_string_column_are_never_passed_on():
    ctx = copy.deepcopy(CONTEXT)
    column = next(c for c in ctx["columns"] if c["name"] == "customer_id")
    column["profile"].update(min="C-0001", max="C-9999")  # not something the context job writes
    stats = {c["name"]: c["stats"] for c in me.fact_sheet(ctx)["columns"]}
    assert "min" not in stats["customer_id"] and "C-0001" not in json.dumps(me.fact_sheet(ctx))


def test_a_context_file_that_lists_too_many_values_still_sends_none():
    ctx = copy.deepcopy(CONTEXT)
    column = next(c for c in ctx["columns"] if c["name"] == "customer_id")
    column["profile"]["distinct"] = 60
    column["profile"]["top_values"] = [{"value": f"SECRET{i}", "count": 1} for i in range(5)]
    assert "SECRET" not in json.dumps(me.fact_sheet(ctx))
    column["profile"]["distinct"] = 5
    column["profile"]["top_values"] = [{"value": f"SECRET{i}", "count": 1} for i in range(9)]
    assert "SECRET" not in json.dumps(me.fact_sheet(ctx))


def test_the_hash_ignores_the_statistics_but_not_the_table():
    base = me.fact_sheet_hash(me.fact_sheet(CONTEXT))
    later = copy.deepcopy(CONTEXT)
    later["row_count"] = 99999  # the row count and every statistic are in the sheet, not the hash
    later["generated_at"] = "2027-01-01T00:00:00Z"
    for col in later["columns"]:
        col["profile"]["empty_pct"] = 12.5
        col["profile"]["max"] = "x"
        for v in col["profile"]["top_values"]:
            v["count"] += 7
    assert me.fact_sheet_hash(me.fact_sheet(later)) == base
    changed = copy.deepcopy(CONTEXT)
    changed["columns"][0]["description"] = "A different description."
    assert me.fact_sheet_hash(me.fact_sheet(changed)) != base
    added = copy.deepcopy(CONTEXT)
    added["columns"].append({"name": "new_col", "type": "string", "description": "",
                             "tests": [], "profile": {}})
    assert me.fact_sheet_hash(me.fact_sheet(added)) != base


# ---------- the prompt and the area list ----------
def test_the_statistics_are_in_the_prompt():
    prompt = me.build_prompt(TEMPLATE, me.fact_sheet(CONTEXT), AREAS, KINDS)
    assert '"row_count": 60' in prompt
    assert '"empty_pct": 20.0' in prompt and '"distinct": 4' in prompt  # discount, status
    assert '"min": 1.0' in prompt and '"max": 60.0' in prompt  # order_id
    assert '"min": "2026-11-01T10:00:00"' in prompt  # order_ts
    assert "distinct count close to row_count suggests a unique identifier" in TEMPLATE


def test_the_business_areas_are_the_agreed_nine_and_the_prompt_pastes_them():
    assert AREAS == ["Customers", "Catalog", "Orders", "Payments", "Returns", "Fulfilment",
                     "Shopping activity", "Sales reporting", "Data platform"]
    assert "{business_areas}" in TEMPLATE and "{fact_sheet}" in TEMPLATE
    prompt = me.build_prompt(TEMPLATE, me.fact_sheet(CONTEXT), AREAS, KINDS)
    assert " | ".join(AREAS) in prompt and "customer_id, other" in prompt
    assert not any(token in prompt for token in ("{business_areas}", "{pii_kinds}", "{fact_sheet}"))
    assert '"table": "edp_beta_silver.orders"' in prompt
    assert prompt.count("{") >= 2  # the JSON example in the template keeps its braces


def test_the_checker_uses_the_same_list_as_the_prompt():
    sheet = me.fact_sheet(CONTEXT)
    for area in AREAS:
        assert me.check_answer(good_answer(business_area=area), sheet, AREAS, KINDS) == []
    errors = me.check_answer(good_answer(business_area="Marketing"), sheet, AREAS, KINDS)
    assert len(errors) == 1 and "'Marketing' is not one of: Customers, Catalog" in errors[0]


# ---------- the checks ----------
def test_extract_json():
    assert me.extract_json('{"a": 1}') == {"a": 1}
    assert me.extract_json('```json\n{"a": 1}\n```') == {"a": 1}
    with pytest.raises(ValueError, match="not valid JSON"):
        me.extract_json('{"a": 1,')
    with pytest.raises(ValueError, match="not valid JSON"):
        me.extract_json("Here is the answer: {}")


@pytest.mark.parametrize("change,message", [
    (lambda a: a["columns"].pop(), "missing columns: ord_ref_2"),
    (lambda a: a["columns"].append({"name": "extra", "description": "x", "pii": "no",
                                    "pii_kind": None}), "columns not in the fact sheet: extra"),
    (lambda a: a["columns"].append(dict(a["columns"][0])), "columns listed twice: order_id"),
    (lambda a: a.update(table_description=""), "table_description is missing or empty"),
    (lambda a: a.update(table_description="x" * 800), "longer than 700"),
    (lambda a: a["columns"][1].update(description=" "), "customer_id: description is missing"),
    (lambda a: a["columns"][0].update(pii=None), "order_id: pii must be"),
    (lambda a: a["columns"][0].update(pii="maybe"), "order_id: pii must be"),
    (lambda a: a["columns"][1].update(pii_kind=None), "customer_id: pii_kind must be one of"),
    (lambda a: a["columns"][1].update(pii_kind="ssn"), "customer_id: pii_kind must be one of"),
    (lambda a: a["columns"][0].update(pii_kind="name"), "order_id: pii_kind must be null"),
    (lambda a: a.update(columns="all"), "columns must be a list"),
])
def test_check_answer_finds_each_problem(change, message):
    answer = good_answer()
    change(answer)
    errors = me.check_answer(answer, me.fact_sheet(CONTEXT), AREAS, KINDS)
    assert any(message in e for e in errors), errors


def test_a_list_is_not_an_answer():
    assert me.check_answer([1], me.fact_sheet(CONTEXT), AREAS, KINDS) == [
        "the answer must be one JSON object"]


# ---------- the job ----------
def test_a_good_answer_becomes_a_draft_with_every_column_and_its_cost():
    s3, bedrock = bucket_with(CONTEXT), FakeBedrock(good_answer())
    summary = me.run(s3, bedrock, args(), now=None)
    assert summary["drafted"] == ["edp_beta_silver.orders"] and not summary["rejected"]
    (call,) = bedrock.calls
    assert call["modelId"] == "amazon.nova-pro-v1:0"
    assert call["inferenceConfig"] == {"maxTokens": 4000, "temperature": 0}
    sent = call["messages"][0]["content"][0]["text"]
    assert " | ".join(AREAS) in sent
    assert '"row_count": 60' in sent and '"empty_pct": 20.0' in sent  # the statistics went along
    draft = stored(s3, "_metadata/drafts/edp_beta_silver.orders.json")
    assert draft["status"] == "draft" and draft["business_area"] == "Orders"
    assert [c["name"] for c in draft["columns"]] == [c["name"] for c in CONTEXT["columns"]]
    cust = next(c for c in draft["columns"] if c["name"] == "customer_id")
    assert (cust["pii"], cust["pii_kind"]) == ("yes", "customer_id")
    assert draft["fact_sheet_hash"] == me.fact_sheet_hash(me.fact_sheet(CONTEXT))
    assert draft["prompt_version"] == "v1" and draft["attempts"] == 1
    assert draft["usage"] == {"input_tokens": 2000, "output_tokens": 500, "cost_usd": 0.0032}
    assert summary["cost_usd"] == 0.0032


def test_broken_json_gets_one_more_try_with_the_reason():
    s3 = bucket_with(CONTEXT)
    bedrock = FakeBedrock('{"table_description": "x", ', good_answer())
    summary = me.run(s3, bedrock, args())
    assert summary["drafted"] and len(bedrock.calls) == 2
    second = bedrock.calls[1]["messages"]
    assert [m["role"] for m in second] == ["user", "assistant", "user"]
    assert "not valid JSON" in second[2]["content"][0]["text"]
    draft = stored(s3, "_metadata/drafts/edp_beta_silver.orders.json")
    assert draft["attempts"] == 2
    assert draft["usage"]["input_tokens"] == 4000  # both calls are paid for and counted


def test_a_missing_column_is_named_in_the_retry():
    short = good_answer()
    short["columns"].pop(3)
    missing = CONTEXT["columns"][3]["name"]
    s3, bedrock = bucket_with(CONTEXT), FakeBedrock(short, good_answer())
    me.run(s3, bedrock, args())
    assert f"missing columns: {missing}" in bedrock.calls[1]["messages"][2]["content"][0]["text"]
    assert "_metadata/drafts/edp_beta_silver.orders.json" in s3.objects


def test_an_area_not_in_the_list_is_retried_and_the_list_is_repeated():
    s3 = bucket_with(CONTEXT)
    bedrock = FakeBedrock(good_answer(business_area="Marketing"), good_answer())
    me.run(s3, bedrock, args())
    text = bedrock.calls[1]["messages"][2]["content"][0]["text"]
    assert "'Marketing' is not one of: Customers, Catalog, Orders" in text
    assert stored(s3, "_metadata/drafts/edp_beta_silver.orders.json")["business_area"] == "Orders"


def test_two_wrong_answers_go_to_rejected_and_the_next_table_still_runs():
    first, second = other_context("customers"), CONTEXT  # customers sorts before orders
    short = good_answer(first)
    short["columns"].pop()
    s3 = bucket_with(first, second)
    bedrock = FakeBedrock(short, "not json at all", good_answer(second))
    summary = me.run(s3, bedrock, args())
    assert summary["rejected"] == ["edp_beta_silver.customers"]
    assert summary["drafted"] == ["edp_beta_silver.orders"]
    assert "_metadata/drafts/edp_beta_silver.customers.json" not in s3.objects
    rejected = stored(s3, "_metadata/rejected/edp_beta_silver.customers.json")
    assert rejected["errors"][0][0].startswith("missing columns:")
    assert "not valid JSON" in rejected["errors"][1][0]
    assert rejected["answers"][1] == "not json at all" and rejected["usage"]["input_tokens"] == 4000


def test_an_unchanged_table_is_skipped_and_a_changed_one_is_asked_again():
    s3, bedrock = bucket_with(CONTEXT), FakeBedrock(good_answer(), good_answer())
    me.run(s3, bedrock, args())
    assert len(bedrock.calls) == 1
    summary = me.run(s3, bedrock, args())  # nothing changed: no call
    assert summary["skipped"] == ["edp_beta_silver.orders"] and len(bedrock.calls) == 1
    later = copy.deepcopy(CONTEXT)  # only counts and dates moved: still unchanged
    later["row_count"] += 100
    later["generated_at"] = "2027-02-02T00:00:00Z"
    s3.objects[f"{me.CONTEXT_PREFIX}edp_beta_silver.orders.json"] = json.dumps(later)
    assert me.run(s3, bedrock, args())["skipped"] and len(bedrock.calls) == 1
    later["description"] = "Orders, now described differently in dbt."
    s3.objects[f"{me.CONTEXT_PREFIX}edp_beta_silver.orders.json"] = json.dumps(later)
    assert me.run(s3, bedrock, args())["drafted"] == ["edp_beta_silver.orders"]
    assert len(bedrock.calls) == 2


def test_a_row_count_change_alone_does_not_send_the_table_again():
    s3, bedrock = bucket_with(CONTEXT), FakeBedrock(good_answer(), good_answer())
    me.run(s3, bedrock, args())
    grown = copy.deepcopy(CONTEXT)
    grown["row_count"] = 61
    for col in grown["columns"]:
        col["profile"]["distinct"] = col["profile"]["distinct"] + 1
        col["profile"]["empty_pct"] = 50.0
    s3.objects[f"{me.CONTEXT_PREFIX}edp_beta_silver.orders.json"] = json.dumps(grown)
    summary = me.run(s3, bedrock, args())
    assert summary["skipped"] == ["edp_beta_silver.orders"] and len(bedrock.calls) == 1
    # but the statistics would go along the next time the table is sent
    grown["description"] = "Changed in dbt."
    s3.objects[f"{me.CONTEXT_PREFIX}edp_beta_silver.orders.json"] = json.dumps(grown)
    me.run(s3, bedrock, args())
    assert '"row_count": 61' in bedrock.calls[1]["messages"][0]["content"][0]["text"]


def test_a_new_prompt_version_asks_again():
    s3, bedrock = bucket_with(CONTEXT), FakeBedrock(good_answer(), good_answer())
    me.run(s3, bedrock, args())
    s3.objects[me.PROMPT_KEY.format(version="v2")] = TEMPLATE
    run_args = args()
    run_args.prompt_version = "v2"
    assert me.run(s3, bedrock, run_args)["drafted"] and len(bedrock.calls) == 2
    assert stored(s3, "_metadata/drafts/edp_beta_silver.orders.json")["prompt_version"] == "v2"


def test_an_api_error_on_one_table_does_not_stop_the_others():
    first = other_context("customers")
    s3 = bucket_with(first, CONTEXT)
    bedrock = FakeBedrock(RuntimeError("ThrottlingException"), good_answer(CONTEXT))
    summary = me.run(s3, bedrock, args())
    assert summary["drafted"] == ["edp_beta_silver.orders"]
    assert summary["errors"] == ["edp_beta_silver.customers: RuntimeError: ThrottlingException"]


def test_only_limits_the_tables_and_the_job_writes_only_under_metadata_drafts_and_rejected():
    s3 = bucket_with(other_context("customers"), CONTEXT)
    bedrock = FakeBedrock(good_answer(CONTEXT))
    run_args = args()
    run_args.only = ["edp_beta_silver.orders"]
    me.run(s3, bedrock, run_args)
    assert len(bedrock.calls) == 1
    assert s3.puts == ["_metadata/drafts/edp_beta_silver.orders.json"]


# ---------- the files ----------
def test_the_job_is_python_3_9_syntax_and_calls_no_catalog_api():
    source = (ROOT / "glue/metadata_enrich.py").read_text()
    ast.parse(source, feature_version=(3, 9))  # Glue's Python shell is 3.9
    assert "glue_client" not in source and "update_table" not in source
    assert "boto3.client(\"glue\")" not in source
    assert "amazon.nova-pro" not in source  # the model id lives in the price config, once
    assert PRICE["model_id"] == "amazon.nova-pro-v1:0"
