"""Draft semantic/<table>.yaml for the agent tables (Day 13, D1).

    .venv/bin/python scripts/draft_semantic.py [--stage beta] [--offline]

For each of the 12 agent tables it reads dbt/models/schema.yml (description, column text, the
meta.pii tags, accepted_values tests) and the column types of the live Gold view in the Glue Catalog
(read-only; --offline uses dbt/target/manifest.json data types instead, "unknown" if it has none),
and creates semantic/<table>.yaml if it does not exist yet. It NEVER overwrites a file: an edited
file stays as it is. The draft holds the facts a machine can know (columns, types, text, PII, the
masking each PII class gets); grain, joins, definitions, rules, synonyms and samples are filled in
by hand and marked review: true where unsure.

Masking by PII class (docs/text_to_sql.md):  direct -> dropped,  id -> hashed,  none -> kept.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = ROOT / "dbt" / "models" / "schema.yml"
MANIFEST = ROOT / "dbt" / "target" / "manifest.json"
SEMANTIC_DIR = ROOT / "semantic"

# The 12 agent tables (docs/text_to_sql.md says why these, and why not the others).
AGENT_TABLES = (
    "fact_orders", "fact_order_items", "fact_returns", "fact_payments",
    "dim_customer", "dim_product", "dim_date",
    "agg_daily_sales_by_category", "agg_weekly_returns_by_product",
    "completed_orders", "daily_revenue", "agg_daily_funnel_by_device",
)
MASKING = {"direct": "dropped", "id": "hashed", "none": "kept"}
DIRECT_KINDS = {"name", "email", "phone", "address"}
MAX_ALLOWED_VALUES = 12


def pii_class(meta: dict) -> str:
    """none | direct | id, from a dbt column's meta (pii: "yes"/"no", pii_kind)."""
    if str((meta or {}).get("pii", "no")).lower() != "yes":
        return "none"
    return "direct" if (meta or {}).get("pii_kind") in DIRECT_KINDS else "id"


def allowed_values(column: dict) -> list:
    for test in column.get("data_tests") or column.get("tests") or []:
        if isinstance(test, dict) and "accepted_values" in test:
            args = test["accepted_values"]
            values = (args.get("arguments") or args).get("values") or []
            if len(values) <= MAX_ALLOWED_VALUES:
                return list(values)
    return []


def clean(text) -> str:
    return " ".join(str(text or "").split())


def glue_types(stage: str, table: str) -> dict:
    import boto3

    got = boto3.client("glue").get_table(DatabaseName=f"edp_{stage}_gold", Name=table)["Table"]
    columns = got.get("StorageDescriptor", {}).get("Columns", [])
    return {c["Name"]: c["Type"] for c in columns}


def manifest_types(table: str) -> dict:
    nodes = json.loads(MANIFEST.read_text())["nodes"]
    for node in nodes.values():
        if node.get("resource_type") == "model" and node["name"] == table:
            return {n: c.get("data_type") or "unknown" for n, c in node.get("columns", {}).items()}
    return {}


def draft(table: str, model: dict, types: dict) -> dict:
    columns = []
    for col in model.get("columns", []):
        cls = pii_class(col.get("meta"))
        entry = {
            "name": col["name"],
            "type": types.get(col["name"], "unknown"),
            "description": clean(col.get("description")),
        }
        values = allowed_values(col)
        if values:
            entry["allowed_values"] = values
        entry["pii"] = cls
        entry["masked"] = MASKING[cls]
        columns.append(entry)
    return {
        "table": table,
        "agent_table": table,
        "description": clean(model.get("description")),
        "grain": "",
        "columns": columns,
        "joins": [],
        "definitions": [],
        "rules": [],
        "synonyms": [],
        "samples": [],
        "review": True,
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--stage", default="beta")
    parser.add_argument("--offline", action="store_true", help="types from dbt's manifest, no AWS")
    args = parser.parse_args(argv)
    models = {m["name"]: m for m in yaml.safe_load(SCHEMA.read_text())["models"]}
    SEMANTIC_DIR.mkdir(exist_ok=True)
    for table in AGENT_TABLES:
        path = SEMANTIC_DIR / f"{table}.yaml"
        if path.exists():
            print(f"keep    {path.relative_to(ROOT)} (exists, not touched)")
            continue
        types = manifest_types(table) if args.offline else glue_types(args.stage, table)
        text = yaml.safe_dump(draft(table, models[table], types), sort_keys=False, width=100,
                              allow_unicode=True)
        path.write_text(text)
        print(f"created {path.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
