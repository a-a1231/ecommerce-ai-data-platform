"""Offline check of contracts/orders.yaml against the repo. No AWS, no dbt connection.

    .venv/bin/python scripts/check_contract.py            # exit 1 and one line per problem

Silver side: the columns and types of config/silver/orders.json (renames applied, constants added).
Gold side: the columns of dbt/models/fact_orders.sql, with types inferred by sqlglot from the Silver
types and the models it refs. A column the contract lists must exist with the same type; a column
the contract does not list is allowed. Needs pyyaml and sqlglot (the dev extra).
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

import yaml
from sqlglot import parse_one
from sqlglot.optimizer.annotate_types import annotate_types
from sqlglot.optimizer.qualify import qualify

ROOT = Path(__file__).resolve().parents[1]
CONTRACT = "contracts/orders.yaml"


def _norm(type_: str) -> str:
    text = type_.lower().replace(" ", "")
    return {"integer": "int", "varchar": "string", "text": "string"}.get(text, text)


def silver_config(root: Path, table: str) -> dict:
    return json.loads((root / f"config/silver/{table}.json").read_text())


def silver_columns(root: Path, table: str) -> dict:
    """{column: type} as the Silver job writes it."""
    cfg = silver_config(root, table)
    columns = {cfg["renames"].get(c["name"], c["name"]): c["type"] for c in cfg["columns"]}
    columns.update({name: "string" for name in cfg["constants"]})
    return columns


def _strip_jinja(sql: str) -> str:
    sql = re.sub(r"\{\{\s*source\(\s*'silver'\s*,\s*'(\w+)'\s*\)\s*\}\}", r"\1", sql)
    sql = re.sub(r"\{\{\s*ref\(\s*'(\w+)'\s*\)\s*\}\}", r"\1", sql)
    return re.sub(r"\{\{\s*to_eastern_date\(\s*'([\w.]+)'\s*\)\s*\}\}", r"CAST(\1 AS DATE)", sql)


def model_columns(root: Path, model: str) -> dict:
    """{column: type} of a dbt model's final select."""
    schema = {
        t: {**silver_columns(root, t), "_is_valid": "boolean"}
        for t in ("orders", "order_status", "payments")
    }
    # dim_customer's columns that fact_orders reads (the model itself needs the snapshot)
    schema["dim_customer"] = {"customer_key": "string", "customer_id": "string",
                              "valid_from": "timestamp", "valid_to": "timestamp"}

    def infer(name: str) -> dict:
        sql = _strip_jinja((root / f"dbt/models/{name}.sql").read_text())
        tree = qualify(parse_one(sql, read="athena"), schema=schema, dialect="athena")
        tree = annotate_types(tree, schema=schema, dialect="athena")
        return {p.alias_or_name: p.type.sql("spark") for p in tree.selects}

    if model != "order_revenue":
        schema["order_revenue"] = infer("order_revenue")
    return infer(model)


def _compare(layer: str, promised: dict, actual: dict) -> list[str]:
    problems = []
    for name, spec in promised.items():
        if name not in actual:
            problems.append(f"{layer}: column {name} is in the contract but not built "
                            "(dropped or renamed)")
        elif _norm(actual[name]) != _norm(spec["type"]):
            problems.append(f"{layer}: column {name} is {_norm(actual[name])}, "
                            f"the contract says {_norm(spec['type'])}")
    return problems


def check(root: Path = ROOT) -> list[str]:
    """Every difference between the contract and the repo; an empty list is a pass."""
    contract = yaml.safe_load((root / CONTRACT).read_text())
    cfg = silver_config(root, "orders")
    silver, gold = contract["silver"], contract["gold"]
    problems = _compare("silver", silver["columns"], silver_columns(root, "orders"))

    if list(silver["primary_key"]) != cfg["keys"]:
        problems.append(f"silver: key is {cfg['keys']}, the contract says {silver['primary_key']}")
    allowed = {cfg["renames"].get(c, c): sorted(set(m.values()))
               for c, m in cfg["status_map"].items()}
    allowed.update({c: sorted(v) for c, v in cfg["validity"].get("accepted", {}).items()})
    required = {cfg["renames"].get(c, c) for c in cfg["dq"]["required"]}
    for name, spec in silver["columns"].items():
        if "allowed" in spec and sorted(spec["allowed"]) != allowed.get(name):
            problems.append(f"silver: {name} allows {allowed.get(name)}, "
                            f"the contract says {sorted(spec['allowed'])}")
        if spec.get("required") and name not in required:
            problems.append(f"silver: {name} is no longer a required column in the DQ rules")

    try:
        built = model_columns(root, "fact_orders")
    except Exception as err:  # sqlglot raises several types; any of them means "cannot build"
        problems.append(f"gold: fact_orders no longer resolves against the Silver columns: {err}")
    else:
        problems += _compare("gold", gold["columns"], built)

    schema_yml = yaml.safe_load((root / "dbt/models/schema.yml").read_text())
    fact = next(m for m in schema_yml["models"] if m["name"] == "fact_orders")
    tests = {c["name"]: c.get("data_tests", []) for c in fact["columns"]}
    for key in gold["primary_key"]:
        if not {"unique", "not_null"} <= {t for t in tests.get(key, []) if isinstance(t, str)}:
            problems.append(f"gold: key {key} has no unique + not_null test in schema.yml")

    source = json.loads((root / "config/sources/orders.json").read_text())
    promised = contract["freshness"]["source_sla_minutes"]
    if source["sla_minutes"] != promised:
        problems.append(f"freshness: source SLA is {source['sla_minutes']} min, "
                        f"the contract says {promised}")
    return problems


def main() -> int:
    problems = check()
    for line in problems:
        print(f"CONTRACT BROKEN {line}")
    print(f"contracts/orders.yaml: {'FAIL' if problems else 'OK'} ({len(problems)} problem(s))")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
