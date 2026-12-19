"""semantic/*.yaml (Day 13): the structure, the link to dbt's columns, and the sample SQL (offline).

The sample SQL is parsed with sqlglot (Trino, which is what Athena engine 3 speaks) and its columns
are resolved against the AGENT tables: the columns that survive the masking, so a sample that
names a dropped column fails here, before it fails on Athena.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

import pytest
import sqlglot
import yaml
from sqlglot import exp
from sqlglot.errors import OptimizeError
from sqlglot.optimizer.qualify import qualify

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import build_agent_views as bav  # noqa: E402
import draft_semantic as ds  # noqa: E402

DOCS = bav.load_semantic(ROOT / "semantic")
DBT = {m["name"]: m for m in yaml.safe_load((ROOT / "dbt/models/schema.yml").read_text())["models"]}
TOP_KEYS = ["table", "agent_table", "description", "grain", "columns", "joins", "definitions",
            "rules", "synonyms", "samples"]
PII = {"none", "direct", "id"}
MASKED = {"kept", "dropped", "hashed"}
RELATIONSHIPS = {"one_to_one", "one_to_many", "many_to_one", "many_to_many"}


def test_exactly_the_twelve_agent_tables_have_a_yaml():
    assert set(DOCS) == set(ds.AGENT_TABLES) and len(DOCS) == 12
    for path in (ROOT / "semantic").glob("*.yaml"):
        assert yaml.safe_load(path.read_text())["table"] == path.stem


@pytest.mark.parametrize("table", sorted(DOCS))
def test_structure(table):
    doc = DOCS[table]
    for key in TOP_KEYS:
        assert key in doc, f"{table}: missing {key}"
    assert doc["agent_table"] == table
    for key in ("description", "grain"):
        assert isinstance(doc[key], str) and len(doc[key].strip()) > 10, f"{table}.{key}"
    for key in ("joins", "definitions", "rules", "synonyms", "samples", "columns"):
        assert isinstance(doc[key], list), f"{table}.{key} is not a list"
    assert doc["definitions"] and doc["synonyms"], table
    assert 1 <= len(doc["samples"]) <= 2, f"{table}: 1-2 samples"
    assert doc.get("review", False) in (True, False)
    names = [c["name"] for c in doc["columns"]]
    assert len(names) == len(set(names)), f"{table}: duplicate columns"
    for col in doc["columns"]:
        for key in ("name", "type", "description", "pii", "masked"):
            assert col.get(key), f"{table}.{col.get('name')}: missing {key}"
        assert col["pii"] in PII and col["masked"] in MASKED, (table, col["name"])
        assert col["type"] != "unknown", (table, col["name"])
        if "allowed_values" in col:
            assert isinstance(col["allowed_values"], list) and col["allowed_values"]
    for sample in doc["samples"]:
        assert sample["question"].strip() and sample["sql"].strip()


@pytest.mark.parametrize("table", sorted(DOCS))
def test_masking_follows_the_pii_class(table):
    for col in DOCS[table]["columns"]:
        assert col["masked"] == ds.MASKING[col["pii"]], (table, col["name"])


@pytest.mark.parametrize("table", sorted(DOCS))
def test_every_column_is_in_dbt_with_the_same_pii_tag_and_none_is_missing(table):
    dbt_cols = {c["name"]: c for c in DBT[table]["columns"]}
    yaml_cols = {c["name"]: c for c in DOCS[table]["columns"]}
    assert set(yaml_cols) == set(dbt_cols), (
        f"{table}: only in YAML {set(yaml_cols) - set(dbt_cols)}, "
        f"only in dbt {set(dbt_cols) - set(yaml_cols)}")
    for name, col in yaml_cols.items():
        assert col["pii"] == ds.pii_class(dbt_cols[name].get("meta")), (table, name)


def test_customer_ids_are_hashed_everywhere_and_nothing_else_is():
    hashed = {(t, c["name"]) for t, d in DOCS.items() for c in d["columns"]
              if c["masked"] == "hashed"}
    assert hashed == {
        ("fact_orders", "customer_key"), ("fact_orders", "customer_id"),
        ("fact_order_items", "customer_key"),
        ("fact_returns", "customer_key"), ("fact_returns", "customer_id"),
        ("dim_customer", "customer_key"), ("dim_customer", "customer_id"),
        ("completed_orders", "customer_id"),
    }
    assert not [c for d in DOCS.values() for c in d["columns"] if c["masked"] == "dropped"]


@pytest.mark.parametrize("table", sorted(DOCS))
def test_joins_point_at_agent_tables_and_existing_columns(table):
    cols = {t: {c["name"] for c in d["columns"]} for t, d in DOCS.items()}
    for join in DOCS[table]["joins"]:
        assert join["to"] in DOCS and join["relationship"] in RELATIONSHIPS, join
        refs = re.findall(r"\b([a-z_]+)\.([a-z_]+)\b", join["on"])
        assert refs, join
        for t, c in refs:
            assert t in DOCS and c in cols[t], f"{table}: {join['on']} names {t}.{c}"


def agent_schema() -> dict:
    return {t: {c["name"]: "varchar" for c in bav.kept_columns(d)} for t, d in DOCS.items()}


def all_samples():
    return [(t, s) for t, d in sorted(DOCS.items()) for s in d["samples"]]


@pytest.mark.parametrize("table,sample", all_samples(),
                         ids=[f"{t}-{i}" for i, (t, _) in enumerate(all_samples())])
def test_sample_sql_parses_and_uses_only_agent_tables_and_their_columns(table, sample):
    (tree,) = sqlglot.parse(sample["sql"], read="trino")
    assert isinstance(tree, exp.Select), "a sample is one SELECT"
    used = {t.name for t in tree.find_all(exp.Table)}
    assert used and used <= set(DOCS), f"{table}: tables {used - set(DOCS)} are not agent tables"
    for t in tree.find_all(exp.Table):
        assert not t.db, f"{table}: use bare agent table names, not {t.sql()}"
    try:
        qualify(tree, schema=agent_schema(), dialect="trino", validate_qualify_columns=True,
                identify=False)
    except OptimizeError as err:
        pytest.fail(f"{table}: {err}")
    dropped = {c["name"] for d in DOCS.values() for c in d["columns"] if c["masked"] == "dropped"}
    named = {c.name for c in tree.find_all(exp.Column)}
    assert not named & dropped, f"{table}: sample names dropped columns {named & dropped}"
    assert not tree.find(exp.Star) or tree.find(exp.Count), "no SELECT * in a sample"


def test_sample_sql_is_read_only():
    for _, sample in all_samples():
        for kind in (exp.Insert, exp.Delete, exp.Update, exp.Create, exp.Drop):
            assert not sqlglot.parse_one(sample["sql"], read="trino").find(kind)
