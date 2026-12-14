"""glue/metadata_context.py: what goes into a table's context JSON, and what never does.

The rule under test: no sample rows and no raw values, except the top values of a column with at
most 20 distinct values that is not personal data and not a key or an id. The Spark tests run the
real Deequ profiler on tables full of sentinel values and search the JSON text for them."""
# ruff: noqa: F811  (the spark fixture is imported, then used as an argument)
from __future__ import annotations

import json
import os
import sys
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest

os.environ["SPARK_VERSION"] = "3.5"  # pydeequ reads it on import (Glue 5.0 is Spark 3.5.4)
sys.path.insert(0, "glue")
import metadata_context as mc  # noqa: E402
from tests.test_silver import spark  # noqa: E402,F401  (a fixture)

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests/fixtures"
MANIFEST = json.loads((FIXTURES / "dbt_manifest_small.json").read_text())
NOW = datetime(2026, 12, 14, 12, 0, tzinfo=UTC)


# ---------- the rule: which columns may list values ----------
@pytest.mark.parametrize("table,column,distinct,keys,allowed,type_", [
    ("orders", "status", 4, (), True, None),
    ("orders", "is_test", 2, (), True, None),
    ("orders", "status", 20, (), True, None),  # the limit itself is allowed
    ("orders", "status", 21, (), False, None),  # one more is not
    ("orders", "status", 0, (), False, None),
    ("orders", "status", None, (), False, None),
    ("orders", "order_id", 5, ("order_id",), False, None),  # a key from the config
    ("orders", "customer_id", 5, (), False, None),  # an id, even in a table with few rows
    ("fact_orders", "customer_key", 5, (), False, None),
    ("order_items", "order_item_id", 3, (), False, None),
    ("products", "category_name", 8, (), True, None),  # a name, but not personal data
    ("orders", "billing_email", 3, (), False, None),  # personal data by name
    ("orders", "phone", 3, (), False, None),
    ("orders", "ship_address", 3, (), False, None),
    ("customers", "full_name", 5, (), False, None),
    ("customers", "email", 5, (), False, None),
    ("customers", "cust_src_cd", 5, (), False, None),  # in the PII tables only the listed columns
    ("customers", "region", 5, (), True, None),
    ("customers", "account_status", 3, (), True, None),
    ("dim_customer", "segment", 3, (), True, None),
    ("dim_customer", "customer_id", 3, (), False, None),
    ("orders", "discount_amount", 1, (), False, "decimal(12,2)"),  # money: a decimal column
    ("orders", "discount_amount", 1, (), False, "double"),  # money: a name ending _amount
    ("orders", "total", 3, (), False, "decimal(10,2)"),  # money by type alone
    ("products", "list_price", 3, (), False, "int"),  # money by name: price
    ("products", "unit_price_usd", 3, (), False, "string"),
    ("orders", "amount_status", 3, (), True, "string"),  # "amount" inside a name is not money
])
def test_may_list_values(table, column, distinct, keys, allowed, type_):
    assert mc.may_list_values(table, column, distinct, keys, type_) is allowed


def ctx(columns, name="orders"):
    return {"table": f"edp_beta_silver.{name}", "name": name, "columns": columns}


def col(name, type_, **profile):
    return {"name": name, "type": type_, "profile": {"type": type_, **profile}}


def test_the_guard_accepts_allowed_profiles():
    mc.check_no_raw_values(ctx([
        col("status", "string", distinct=4, top_values=[{"value": "open", "count": 3}]),
        col("total_amount", "decimal(12,2)", distinct=900, min="1.00", max="99.00", top_values=[]),
        col("order_ts", "timestamp", distinct=900, min="2026-01-01T00:00:00", max="2026-12-01"),
    ]))


@pytest.mark.parametrize("column,error", [
    (col("customer_id", "string", distinct=900, top_values=[{"value": "C1", "count": 1}]),
     "values listed where not allowed"),
    (col("email", "string", distinct=3, top_values=[{"value": "a@b.c", "count": 1}]),
     "values listed where not allowed"),
    (col("order_id", "bigint", distinct=3, top_values=[{"value": 1, "count": 1}]),
     "values listed where not allowed"),
    (col("status", "string", distinct=8,
         top_values=[{"value": str(i), "count": 1} for i in range(6)]), "6 top values, max 5"),
    (col("discount_amount", "decimal(12,2)", distinct=1,
         top_values=[{"value": "1.00", "count": 9}]),
     "values listed where not allowed"),
    (col("list_price", "int", distinct=3, top_values=[{"value": 5, "count": 9}]),
     "values listed where not allowed"),
    (col("status", "string", distinct=4, min="a", max="z"), "min/max on a string column"),
    (col("status", "string", distinct=4, sample=["x"]), "profile has \\['sample'\\]"),
    (col("status", "string", distinct=4, top_values=[{"value": "x", "count": 1}], rows=[1]),
     "profile has"),
])
def test_the_guard_rejects_anything_else(column, error):
    with pytest.raises(ValueError, match=error):
        mc.check_no_raw_values(ctx([column]), {"edp_beta_silver.orders": ("order_id",)})


def test_the_guard_knows_the_keys_of_the_table():
    column = col("ord_chan_cd", "string", distinct=3, top_values=[{"value": "x", "count": 1}])
    mc.check_no_raw_values(ctx([column]))  # not a key here: allowed
    with pytest.raises(ValueError):
        mc.check_no_raw_values(ctx([column]), {"edp_beta_silver.orders": ("ord_chan_cd",)})


# ---------- dbt manifest, lineage, owner ----------
def test_the_manifest_gives_description_owner_columns_and_tests():
    index = mc.manifest_index(MANIFEST)
    fact = index["model.edp.fact_orders"]
    assert (fact["description"], fact["owner"]) == ("One row per order.", "data-eng")
    assert fact["columns"]["order_id"] == "Order key."
    tests = {(t["name"], t["column"]) for t in fact["tests"]}
    assert tests == {("unique", "order_id"), ("accepted_values", "status"),
                     ("orders_have_rows", None)}  # a singular test has no column
    accepted = next(t for t in fact["tests"] if t["name"] == "accepted_values")
    assert accepted["args"] == {"values": ["open", "complete"]}  # no model or column_name
    source = index["source.edp.silver.orders"]
    assert source["owner"] == "data-eng" and source["tests"][0]["name"] == "unique"
    assert "seed.edp.ignored" not in index


def test_gold_lineage_is_what_the_model_selects_from():
    index = mc.manifest_index(MANIFEST)
    assert mc.lineage_gold(index["model.edp.fact_orders"], index, "beta") == [
        "edp_beta_gold.dim_customer", "edp_beta_gold.snap_customers", "edp_beta_silver.orders"]


def test_silver_lineage_is_the_bronze_table_and_its_source_systems():
    cfg = json.loads((ROOT / "config/silver/orders.json").read_text())
    source = json.loads((ROOT / "config/sources/orders.json").read_text())
    lineage = mc.lineage_silver(cfg, source, "beta")
    assert lineage["upstream"] == ["edp_beta_bronze.orders"]
    assert lineage["keys"] == ["order_id"] and lineage["renames"] == {"ord_sts_cd": "status"}
    assert lineage["source_systems"] == ["dms.orders", "dms_rebase.orders"]
    assert "source_systems" not in mc.lineage_silver(cfg, None, "beta")


def test_the_live_colour_rule_is_the_one_dbt_uses():
    sys.path.insert(0, str(ROOT / "dbt"))
    import gold_colour

    for text in (None, "", 'select * from "edp_beta_gold_green"."fact_orders"',
                 'select * from "edp_beta_gold_blue"."fact_orders"', "select 1"):
        assert mc.live_colour_from_view(text, "edp_beta_gold") == gold_colour.live_colour_from_view(
            text, "edp_beta_gold")


def test_context_key_and_arguments():
    assert mc.context_key("edp_beta_silver", "orders") == (
        "_metadata/context/edp_beta_silver.orders.json")
    args = mc.parse_args(["--stage", "beta", "--only", "edp_beta_silver.orders, a.b",
                          "--JOB_NAME", "x"])
    assert args.silver_bucket == "edp-beta-silver-496744632397"
    assert args.dbt_manifest == "s3://edp-beta-silver-496744632397/_metadata/dbt/manifest.json"
    assert args.only == ["edp_beta_silver.orders", "a.b"]


# ---------- Spark and Deequ: no raw value leaves except low-cardinality top values ----------
def orders_frame(spark, n=60):
    rows = [
        (i, f"CUST-SECRET-{i:03d}", datetime(2026, 11, 1 + i % 28, 10), Decimal(f"{10 + i}.50"),
         None if i % 5 == 0 else Decimal("1.00"), i % 7 == 0,
         ["open", "complete", "cancelled", "refunded"][i % 4], ["web", "app", "store"][i % 3],
         f"REF-SECRET-{i:03d}")
        for i in range(1, n + 1)
    ]
    ddl = ("order_id bigint, customer_id string, order_ts timestamp, total_amount decimal(12,2), "
           "discount_amount decimal(12,2), is_test boolean, status string, ord_chan_cd string, "
           "ord_ref_2 string")
    return spark.createDataFrame(rows, ddl)


def silver_orders_context(spark):
    df = orders_frame(spark)
    rows, profiles = mc.profile_table(spark, df, "orders", ("order_id",))
    cfg = json.loads((ROOT / "config/silver/orders.json").read_text())
    source = json.loads((ROOT / "config/sources/orders.json").read_text())
    entry = mc.manifest_index(MANIFEST)["source.edp.silver.orders"]
    context = mc.build_context(
        database="edp_beta_silver", table="orders", layer="silver", stage="beta",
        columns=[(f.name, f.dataType.simpleString()) for f in df.schema.fields],
        row_count=rows, profiles=profiles, entry=entry,
        lineage=mc.lineage_silver(cfg, source, "beta"), now=NOW)
    mc.check_no_raw_values(context, {"edp_beta_silver.orders": ("order_id",)})
    return context


def test_silver_orders_context_has_stats_and_no_raw_values(spark):
    pytest.importorskip("pydeequ")
    context = silver_orders_context(spark)
    text = json.dumps(context)
    assert "SECRET" not in text  # no customer id, no reference value anywhere
    by_name = {c["name"]: c["profile"] for c in context["columns"]}
    assert context["row_count"] == 60
    assert abs(by_name["customer_id"]["distinct"] - 60) <= 6  # approximate above 40
    assert by_name["customer_id"]["top_values"] == []
    assert by_name["ord_ref_2"]["top_values"] == [] and by_name["order_id"]["top_values"] == []
    assert by_name["status"]["distinct"] == 4
    assert {v["value"] for v in by_name["status"]["top_values"]} == {
        "open", "complete", "cancelled", "refunded"}
    assert sum(v["count"] for v in by_name["status"]["top_values"]) == 60
    assert {v["value"] for v in by_name["ord_chan_cd"]["top_values"]} == {"web", "app", "store"}
    assert by_name["is_test"]["distinct"] == 2
    assert by_name["discount_amount"]["empty_pct"] == 20.0  # every 5th row is null
    assert by_name["discount_amount"]["distinct"] == 1  # one value, and still not listed:
    assert by_name["discount_amount"]["top_values"] == []  # money never lists values
    assert by_name["order_id"]["empty_pct"] == 0.0
    assert (by_name["order_id"]["min"], by_name["order_id"]["max"]) == (1.0, 60.0)
    assert by_name["total_amount"]["min"] == 11.5 and by_name["total_amount"]["max"] == 70.5
    assert by_name["order_ts"]["min"].startswith("2026-11-0") and by_name["order_ts"]["max"]
    assert by_name["customer_id"]["min"] is None  # a string has no min or max


def test_a_table_of_few_rows_still_lists_no_ids_or_personal_data(spark):
    pytest.importorskip("pydeequ")
    rows = [(i, f"CUST-SECRET-{i}", f"person{i}@secret.example", f"Full Secret{i}",
             ["north", "south"][i % 2], ["gold", "basic"][i % 2]) for i in range(1, 6)]
    df = spark.createDataFrame(
        rows, "customer_id bigint, ext_ref string, email string, full_name string, "
              "region string, segment string")
    _, profiles = mc.profile_table(spark, df, "customers", ())
    assert all(p["distinct"] <= 5 for p in profiles.values())  # all would qualify by count alone
    assert profiles["email"]["top_values"] == [] and profiles["full_name"]["top_values"] == []
    assert profiles["customer_id"]["top_values"] == []
    assert profiles["ext_ref"]["top_values"] == []  # not on the PII tables' allow-list
    assert {v["value"] for v in profiles["region"]["top_values"]} == {"north", "south"}
    assert "secret" not in json.dumps(profiles).lower()


def test_an_empty_table_gives_zero_rows_and_no_values(spark):
    pytest.importorskip("pydeequ")
    rows, profiles = mc.profile_table(spark, orders_frame(spark, 0), "orders", ())
    assert rows == 0
    assert all(p["top_values"] == [] and p["empty_pct"] is None for p in profiles.values())


def test_the_sample_context_for_silver_orders_is_the_fixture(spark):
    """tests/fixtures/context_silver_orders.json is what the job writes for this table (with the
    descriptions, tests and lineage). Regenerate it with UPDATE_FIXTURES=1."""
    pytest.importorskip("pydeequ")
    context = silver_orders_context(spark)
    path = FIXTURES / "context_silver_orders.json"
    if os.environ.get("UPDATE_FIXTURES"):
        path.write_text(json.dumps(context, indent=2) + "\n")
    assert context == json.loads(path.read_text())
