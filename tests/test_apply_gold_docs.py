"""scripts/apply_gold_docs.py: the line-based edit of dbt/models/schema.yml, on a small schema and
on the real one with every row of the real review sheet approved."""
from __future__ import annotations

import csv
import io
import json
import sys
from pathlib import Path

import pytest
import yaml

sys.path.insert(0, "scripts")
import apply_gold_docs as agd  # noqa: E402

import metadata_publish as mp  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
CONFIG = json.loads((ROOT / "config/metadata/business_areas.json").read_text())

SCHEMA = """version: 2

models:
  - name: daily_revenue
    meta:
      owner: data-eng
    description: >
      One row per order day (America/New_York): revenue, number of orders that count and average
      order value.
    columns:
      - name: order_day
        description: Business day.
        data_tests: [unique, not_null]
      - name: revenue
        description: >
          Sum of net_revenue
          over the orders.
        data_tests:
          - not_null

  - name: dim_customer
    meta:
      owner: data-eng
    description: One per customer.
    columns:
      - name: customer_id
        description: Customer id.
        meta:
          note: keep me
          pii: "no"
          pii_kind: other
"""


def row(table, column="", **kw):
    base = {
        "table": table, "column": column, "draft_description": "d", "draft_business_area": "",
        "draft_pii": "", "draft_pii_kind": "", "flag": "", "decision": "fix",
        "final_description": "d2", "final_business_area": "Sales reporting" if not column else "",
        "final_pii": "no" if column else "", "final_pii_kind": "",
    }
    base.update(kw)
    return base


def to_csv(rows):
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=mp.FIELDS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return out.getvalue()


ROWS = [
    row("edp_beta_gold.daily_revenue", final_description='Revenue per day: "net", in USD.',
        draft_business_area="Orders"),
    row("edp_beta_gold.daily_revenue", "order_day", final_description="The New York day."),
    row("edp_beta_gold.daily_revenue", "revenue", final_description="Net revenue, USD."),
    row("edp_beta_gold.daily_revenue", "aov", final_description="Average order value."),
    row("edp_beta_gold.dim_customer", draft_business_area="Orders",
        final_business_area="Customers"),
    row("edp_beta_gold.dim_customer", "customer_id", final_pii="yes", final_pii_kind="customer_id",
        final_description="Customer key."),
]


def models(text):
    return {m["name"]: m for m in yaml.safe_load(text)["models"]}


def test_descriptions_and_meta_are_set_and_tests_are_kept():
    new = agd.apply(SCHEMA, to_csv(ROWS), "beta", CONFIG)
    daily, customer = models(new)["daily_revenue"], models(new)["dim_customer"]
    assert daily["description"] == 'Revenue per day: "net", in USD.'
    assert daily["meta"] == {"owner": "data-eng", "business_area": "Sales reporting"}
    cols = {c["name"]: c for c in daily["columns"]}
    assert cols["order_day"]["description"] == "The New York day."
    assert cols["order_day"]["data_tests"] == ["unique", "not_null"]
    assert cols["revenue"]["description"] == "Net revenue, USD."  # the folded block is replaced
    assert cols["revenue"]["data_tests"] == ["not_null"]
    assert cols["order_day"]["meta"] == {"pii": "no"}  # a string, not a YAML boolean
    assert customer["meta"]["business_area"] == "Customers"


def test_pii_kind_is_set_for_yes_and_removed_for_no_and_other_meta_keys_stay():
    new = agd.apply(SCHEMA, to_csv(ROWS), "beta", CONFIG)
    meta = {c["name"]: c for c in models(new)["dim_customer"]["columns"]}["customer_id"]["meta"]
    assert meta == {"note": "keep me", "pii": "yes", "pii_kind": "customer_id"}
    rows = ROWS[:-1] + [row("edp_beta_gold.dim_customer", "customer_id", final_pii="no")]
    meta = {c["name"]: c for c in models(agd.apply(SCHEMA, to_csv(rows), "beta", CONFIG)
                                         )["dim_customer"]["columns"]}["customer_id"]["meta"]
    assert meta == {"note": "keep me", "pii": "no"}


def test_a_column_the_schema_lacks_is_added_to_that_model_only():
    new = models(agd.apply(SCHEMA, to_csv(ROWS), "beta", CONFIG))
    added = [c for c in new["daily_revenue"]["columns"] if c["name"] == "aov"]
    assert added == [{"name": "aov", "meta": {"pii": "no"}, "description": "Average order value."}]
    assert [c["name"] for c in new["dim_customer"]["columns"]] == ["customer_id"]


def test_applying_twice_changes_nothing_and_unlisted_models_are_untouched():
    once = agd.apply(SCHEMA, to_csv(ROWS), "beta", CONFIG)
    assert agd.apply(once, to_csv(ROWS), "beta", CONFIG) == once
    only_customer = [r for r in ROWS if "dim_customer" in r["table"]]
    new = agd.apply(SCHEMA, to_csv(only_customer), "beta", CONFIG)
    assert models(new)["daily_revenue"] == models(SCHEMA)["daily_revenue"]
    assert new.count("\n  - name: daily_revenue") == 1 and new.endswith("\n")


def test_silver_rows_are_ignored():
    rows = ROWS + [row("edp_beta_silver.orders"), row("edp_beta_silver.orders", "order_id")]
    assert agd.apply(SCHEMA, to_csv(rows), "beta", CONFIG) == agd.apply(
        SCHEMA, to_csv(ROWS), "beta", CONFIG)


@pytest.mark.parametrize("change, message", [
    ({"decision": ""}, "decision is ''"),
    ({"final_business_area": "Marketing"}, "business_area"),
])
def test_a_sheet_that_is_not_fit_is_refused(change, message):
    rows = [dict(r) for r in ROWS]
    rows[0].update(change)
    with pytest.raises(ValueError, match=message):
        agd.apply(SCHEMA, to_csv(rows), "beta", CONFIG)


def test_a_comment_longer_than_glue_accepts_is_refused():
    rows = [dict(r) for r in ROWS]
    rows[1]["final_description"] = "x" * 256
    with pytest.raises(ValueError, match="longer than 255"):
        agd.apply(SCHEMA, to_csv(rows), "beta", CONFIG)


def test_a_model_that_schema_yml_lacks_is_refused():
    with pytest.raises(ValueError, match="no such model"):
        agd.apply(SCHEMA, to_csv([row("edp_beta_gold.ghost"), row("edp_beta_gold.ghost", "a")]),
                  "beta", CONFIG)


def test_the_real_schema_takes_the_real_sheet_without_losing_a_test():
    """The real sheet, with any row still undecided approved as drafted (a stand-in)."""
    rows = list(csv.DictReader((ROOT / "review/metadata_review.csv").open(newline="")))
    for r in rows:
        r["decision"] = r["decision"] or "approve"
    old_text = (ROOT / "dbt/models/schema.yml").read_text()
    new_text = agd.apply(old_text, to_csv(rows), "beta", CONFIG)
    old, new = models(old_text), models(new_text)
    assert set(new) == set(old)
    gold = {r["table"].split(".", 1)[1] for r in rows if r["table"].startswith("edp_beta_gold.")}
    assert gold <= set(new) and len(gold) == 14
    for name, model in old.items():
        assert model.get("data_tests") == new[name].get("data_tests")
        old_cols = {c["name"]: c for c in model["columns"]}
        new_cols = {c["name"]: c for c in new[name]["columns"]}
        assert set(old_cols) <= set(new_cols)
        for col, spec in old_cols.items():
            assert spec.get("data_tests") == new_cols[col].get("data_tests"), (name, col)
    assert agd.apply(new_text, to_csv(rows), "beta", CONFIG) == new_text
    flagged = [r for r in rows if r["table"].startswith("edp_beta_gold.") and not r["column"]]
    for r in flagged:
        model = new[r["table"].split(".", 1)[1]]
        assert model["description"] == r["final_description"]
        assert model["meta"]["business_area"] == r["final_business_area"]
        assert model["meta"]["owner"] == "data-eng"


def test_persist_docs_is_on_for_every_model():
    project = yaml.safe_load((ROOT / "dbt/dbt_project.yml").read_text())
    assert project["models"]["edp"]["+persist_docs"] == {"relation": True, "columns": True}


def test_schema_yml_matches_the_reviewed_sheet():
    """Once every row has a decision, schema.yml must hold exactly the sheet's Gold text; edit the
    sheet and run scripts/apply_gold_docs.py, not schema.yml by hand."""
    sheet = (ROOT / "review/metadata_review.csv").read_text(encoding="utf-8")
    rows = mp.parse_sheet(sheet)
    if any(r["decision"] == "" for r in rows):
        pytest.skip("the sheet is not reviewed yet")
    schema = (ROOT / "dbt/models/schema.yml").read_text(encoding="utf-8")
    assert agd.apply(schema, sheet, "beta", CONFIG) == schema
