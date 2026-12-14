"""Context for each table (Day 10): one JSON per Silver and Gold table, for the metadata search.

    --stage beta  [--only edp_beta_silver.orders,...]  [--dbt_manifest s3://.../manifest.json]

What goes into a table's JSON (docs/decisions: only what describes the table, never its rows):
  - description, owner (meta.owner) and the dbt tests, from dbt's manifest (`dbt parse`);
  - lineage: Silver from config/silver/<table>.json and the Bronze source config, Gold from the
    manifest (what each model selects from);
  - per column, from Deequ's profiler: type, % empty (null), distinct count (exact up to 40,
    approximate above that), min and max for
    numbers, dates and timestamps; and the 5 most common values ONLY for a column with at most 20
    distinct values that is not personal data and not a key or id.
No sample rows, no other raw values. check_no_raw_values() proves that on every JSON before it is
written, so a change that would leak a value fails the job instead of publishing it.

Module level imports are the standard library only; Spark, Deequ and boto3 load where used.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from datetime import UTC, datetime

ACCOUNT = "496744632397"
LOW_CARDINALITY = 20  # a column with more distinct values never lists any
TOP_N = 5
CONTEXT_PREFIX = "_metadata/context/"
MANIFEST_KEY = "_metadata/dbt/manifest.json"
SILVER_CONFIG_PREFIX = "_jobs/config/silver/"
SOURCE_CONFIG_PREFIX = "_jobs/config/sources/"  # in the Bronze bucket
FIXED_GOLD_MODELS = ("dq_history", "dq_daily")  # built into the live Gold database, no colour
PROFILE_KEYS = ("type", "empty_pct", "distinct", "min", "max", "top_values")
NUMERIC_TYPES = ("tinyint", "smallint", "int", "bigint", "float", "double", "decimal")
DATE_TYPES = ("date", "timestamp", "timestamp_ntz")
# Personal data (CLAUDE.md: name, email, phone, address): never lists values, by column name.
PII_COLUMN = re.compile(
    r"(^|_)(full_name|first_name|last_name|email|phone|mobile|address|street|zip|postal|ssn|dob"
    r"|birth)", re.I)
# Keys and ids identify rows; in a small table they would have few enough values to list.
KEY_COLUMN = re.compile(r"(^|_)(id|key|uuid|ref|number)$|_(id|key)_", re.I)
# Money: a decimal column, or a name ending _amount / containing price. Its values are business
# figures, never listed, however few distinct values there are (a table with one discount of 1.00).
MONEY_NAME = re.compile(r"(^|_)amount$|price", re.I)
# Silver customers and Gold dim_customer are the only tables with PII: there, values are listed only
# for these descriptive columns, never by the rule above alone.
PII_TABLES = {"customers": {"region", "segment", "account_status"},
              "dim_customer": {"region", "segment", "account_status", "acquisition_channel",
                               "is_marketing_opt_in", "is_current"}}


# ---------- arguments ----------
def parse_args(argv):
    parser = argparse.ArgumentParser()
    parser.add_argument("--stage", required=True, choices=["beta", "gamma", "prod"])
    parser.add_argument("--silver_bucket", default=None)
    parser.add_argument("--bronze_bucket", default=None)
    parser.add_argument("--dbt_manifest", default=None, help="s3://... or a local path")
    parser.add_argument("--only", default="", help="comma-separated database.table names")
    args, _ = parser.parse_known_args(argv)  # Glue adds its own arguments
    args.silver_bucket = args.silver_bucket or f"edp-{args.stage}-silver-{ACCOUNT}"
    args.bronze_bucket = args.bronze_bucket or f"edp-{args.stage}-bronze-{ACCOUNT}"
    args.dbt_manifest = args.dbt_manifest or f"s3://{args.silver_bucket}/{MANIFEST_KEY}"
    args.only = [t.strip() for t in args.only.split(",") if t.strip()]
    return args


# ---------- what may leave ----------
def is_pii_column(table: str, column: str) -> bool:
    if table in PII_TABLES:
        return column not in PII_TABLES[table]
    return bool(PII_COLUMN.search(column))


def is_money_column(column: str, type_: str | None) -> bool:
    return bool((type_ or "").startswith("decimal") or MONEY_NAME.search(column))


def may_list_values(table: str, column: str, distinct: int, keys=(),
                    type_: str | None = None) -> bool:
    """The only way a raw value reaches the JSON: few distinct values, and not personal data, not
    a key or an id, not money."""
    if distinct is None or distinct > LOW_CARDINALITY or distinct < 1:
        return False
    if is_money_column(column, type_):
        return False
    if column in keys or KEY_COLUMN.search(column) or is_pii_column(table, column):
        return False
    return True


def check_no_raw_values(context: dict, keys_by_table: dict | None = None) -> None:
    """Raise if the JSON holds anything but the agreed fields: a column profile has only
    PROFILE_KEYS, min/max only on numbers and dates (as numbers or ISO text of a date), and top
    values only where may_list_values says so, at most TOP_N of them."""
    table = context["name"]
    keys = (keys_by_table or {}).get(context["table"], ())
    for col in context["columns"]:
        profile = col["profile"]
        extra = set(profile) - set(PROFILE_KEYS)
        if extra:
            raise ValueError(f"{table}.{col['name']}: profile has {sorted(extra)}")
        is_value_type = col["type"].split("(")[0] in NUMERIC_TYPES + DATE_TYPES
        if not is_value_type and (profile.get("min") is not None or profile.get("max") is not None):
            raise ValueError(f"{table}.{col['name']}: min/max on a {col['type']} column")
        top = profile.get("top_values")
        if top:
            if not may_list_values(table, col["name"], profile.get("distinct"), keys, col["type"]):
                raise ValueError(f"{table}.{col['name']}: values listed where not allowed")
            if len(top) > TOP_N:
                raise ValueError(f"{table}.{col['name']}: {len(top)} top values, max {TOP_N}")


# ---------- dbt manifest ----------
def manifest_index(manifest: dict) -> dict:
    """{'<schema>.<name>' key as 'kind:name': info} for models, snapshots and sources:
    description, owner, column descriptions, tests and what it depends on."""
    nodes = {**manifest.get("nodes", {}), **manifest.get("sources", {})}
    tests: dict[str, list] = {}
    for node in manifest.get("nodes", {}).values():
        if node.get("resource_type") != "test":
            continue
        meta = node.get("test_metadata") or {}
        attached = node.get("attached_node")
        parents = [attached] if attached else [
            p for p in node.get("depends_on", {}).get("nodes", [])]
        for parent in parents:
            tests.setdefault(parent, []).append({
                "name": meta.get("name") or node.get("name"),
                "column": node.get("column_name"),
                "args": _test_args(meta.get("kwargs") or {}),
            })
    out = {}
    for uid, node in nodes.items():
        kind = node.get("resource_type")
        if kind not in ("model", "snapshot", "source"):
            continue
        owner = (node.get("meta") or {}).get("owner") or (
            (node.get("config") or {}).get("meta") or {}).get("owner")
        out[uid] = {
            "kind": kind,
            "name": node["name"],
            "schema": node.get("schema"),
            "description": (node.get("description") or "").strip(),
            "owner": owner,
            "columns": {c: (v.get("description") or "").strip()
                        for c, v in (node.get("columns") or {}).items()},
            "tests": tests.get(uid, []),
            "depends_on": [d for d in node.get("depends_on", {}).get("nodes", [])
                           if d.split(".")[0] in ("model", "snapshot", "source")],
        }
    return out


def _test_args(kwargs: dict) -> dict:
    """The test's own arguments (accepted values, relationship target): configuration, not data."""
    return {k: v for k, v in kwargs.items() if k not in ("model", "column_name")}


def table_name(entry: dict, stage: str) -> str:
    """The database.table a manifest entry is known by in the catalog (the live Gold views)."""
    if entry["kind"] == "source":
        return f"edp_{stage}_silver.{entry['name']}"
    return f"edp_{stage}_gold.{entry['name']}"


def lineage_gold(entry: dict, index: dict, stage: str) -> list[str]:
    return sorted(table_name(index[d], stage) for d in entry["depends_on"] if d in index)


# ---------- Silver config ----------
def lineage_silver(cfg: dict, source_cfg: dict | None, stage: str) -> dict:
    """Silver comes from one Bronze table, which comes from the system(s) in the source config."""
    out = {"upstream": [f"edp_{stage}_bronze.{cfg['bronze_table']}"], "keys": cfg.get("keys", [])}
    if cfg.get("renames"):
        out["renames"] = cfg["renames"]
    if source_cfg:
        for table in source_cfg.get("tables", []):
            if table.get("table") == cfg["bronze_table"]:
                out["source_systems"] = sorted({i["system"] for i in table.get("inputs", [])})
    return out


# ---------- the context JSON ----------
def build_context(*, database, table, layer, stage, columns, row_count, profiles, entry=None,
                  lineage=None, now=None, extra=None) -> dict:
    """columns: [(name, type)] in table order; profiles: {name: profile dict from profile_table};
    entry: the dbt manifest entry (description, owner, column descriptions, tests)."""
    entry = entry or {}
    context = {
        "table": f"{database}.{table}",
        "database": database,
        "name": table,
        "layer": layer,
        "stage": stage,
        "description": entry.get("description") or "",
        "owner": entry.get("owner"),
        "row_count": row_count,
        "lineage": lineage or {},
        "tests": [t for t in entry.get("tests", []) if not t.get("column")],
        "columns": [
            {
                "name": name,
                "type": type_,
                "description": (entry.get("columns") or {}).get(name, ""),
                "tests": [t for t in entry.get("tests", []) if t.get("column") == name],
                "profile": profiles.get(name, {}),
            }
            for name, type_ in columns
        ],
        "generated_at": (now or datetime.now(UTC)).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    context.update(extra or {})
    return context


def context_key(database: str, table: str) -> str:
    return f"{CONTEXT_PREFIX}{database}.{table}.json"


# ---------- profiling (Spark and Deequ) ----------
def _jsonable(value):
    if value is None:
        return None
    if isinstance(value, (int, float, str, bool)):
        return value
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)  # Decimal


def profile_table(spark, df, table: str, keys=()) -> tuple[int, dict]:
    """(row count, {column: profile}) with Deequ's column profiler. The profiler's own histogram is
    off (threshold 1), so no value list is built by it; the 5 top values of an allowed column are
    counted here, exactly, after may_list_values has said yes."""
    os.environ["SPARK_VERSION"] = "3.5"  # pydeequ reads this when imported (Glue 5.0: Spark 3.5.4)
    from pydeequ.profiles import ColumnProfilerRunner
    from pyspark.sql import functions as F

    types = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    rows = df.count()
    profiles = {}
    if rows == 0:
        return 0, {c: {"type": t, "empty_pct": None, "distinct": 0, "min": None, "max": None,
                       "top_values": []} for c, t in types.items()}
    result = (ColumnProfilerRunner(spark).onData(df).withLowCardinalityHistogramThreshold(1).run())
    spans = _date_spans(df, types, F)
    exact = _exact_distinct(df, {n: int(p.approximateNumDistinctValues)
                                 for n, p in result.profiles.items()}, F)
    for name, p in result.profiles.items():
        type_ = types[name]
        base = type_.split("(")[0]
        lo = hi = None
        if base in NUMERIC_TYPES:
            lo, hi = getattr(p, "minimum", None), getattr(p, "maximum", None)
        elif base in DATE_TYPES:
            lo, hi = spans.get(name, (None, None))
        distinct = exact.get(name, int(p.approximateNumDistinctValues))
        entry = {
            "type": type_,
            "empty_pct": round((1.0 - float(p.completeness)) * 100, 2),
            "distinct": distinct,
            "min": _jsonable(lo),
            "max": _jsonable(hi),
            "top_values": [],
        }
        if may_list_values(table, name, distinct, keys, type_):
            entry["top_values"] = top_values(df, name, F)
        profiles[name] = entry
    return rows, profiles


def _exact_distinct(df, approx: dict, F) -> dict:
    """Deequ's distinct count is approximate (HyperLogLog, a few percent off). Where it is small
    enough to matter for the 20-value limit (up to twice the limit), count exactly instead."""
    small = [c for c, n in approx.items() if n <= 2 * LOW_CARDINALITY]
    if not small:
        return {}
    row = df.agg(*[F.countDistinct(F.col(c)).alias(c) for c in small]).collect()[0]
    return {c: int(row[c]) for c in small}


def _date_spans(df, types, F) -> dict:
    cols = [c for c, t in types.items() if t.split("(")[0] in DATE_TYPES]
    if not cols:
        return {}
    row = df.agg(*[f(F.col(c)).alias(f"{n}_{c}") for c in cols
                   for n, f in (("lo", F.min), ("hi", F.max))]).collect()[0]
    return {c: (row[f"lo_{c}"], row[f"hi_{c}"]) for c in cols}


def top_values(df, column, F) -> list:
    """The TOP_N most common non-null values and their counts. Only called for allowed columns."""
    rows = (df.where(F.col(column).isNotNull()).groupBy(column).count()
            .orderBy(F.col("count").desc(), F.col(column).cast("string")).limit(TOP_N).collect())
    return [{"value": _jsonable(r[column]), "count": int(r["count"])} for r in rows]


# ---------- Gold colour ----------
def live_colour_from_view(view_text: str | None, database: str) -> str:
    """Same rule as dbt/gold_colour.py (a test keeps them equal): the colour the view reads."""
    import base64

    if not view_text:
        return "none"
    text = view_text
    match = re.search(r"/\* Presto View: (.*?) \*/", view_text, re.S)
    if match:
        text = json.loads(base64.b64decode(match.group(1))).get("originalSql", "")
    found = re.findall(rf"{re.escape(database)}_(blue|green)\b", text)
    return found[0] if found else "none"


def live_colour(glue, stage: str) -> str:
    database = f"edp_{stage}_gold"
    try:
        view = glue.get_table(DatabaseName=database, Name="fact_orders")["Table"]
    except glue.exceptions.EntityNotFoundException:
        return "none"
    return live_colour_from_view(view.get("ViewOriginalText"), database)


# ---------- the job ----------
def read_json(s3, location: str) -> dict:
    if location.startswith("s3://"):
        bucket, _, key = location[5:].partition("/")
        return json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
    with open(location) as handle:
        return json.load(handle)


def list_silver_configs(s3, bucket: str) -> list[str]:
    names = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket,
                                                              Prefix=SILVER_CONFIG_PREFIX):
        for obj in page.get("Contents", []):
            name = obj["Key"][len(SILVER_CONFIG_PREFIX):]
            if name.endswith(".json") and "/" not in name:
                names.append(name[:-len(".json")])
    return sorted(names)


def main(argv=None):
    import boto3

    from iceberg_maintenance import build_session  # shipped with this script

    args = parse_args(sys.argv[1:] if argv is None else argv)
    stage = args.stage
    s3, glue = boto3.client("s3"), boto3.client("glue")
    index = manifest_index(read_json(s3, args.dbt_manifest))
    colour = live_colour(glue, stage)
    spark = build_session(args.silver_bucket)
    failed = []
    keys_by_table = {}
    jobs = []  # (database, table, layer, physical table, entry, lineage)
    for table in list_silver_configs(s3, args.silver_bucket):
        cfg = read_json(s3, f"s3://{args.silver_bucket}/{SILVER_CONFIG_PREFIX}{table}.json")
        try:
            source = read_json(
                s3, f"s3://{args.bronze_bucket}/{SOURCE_CONFIG_PREFIX}{cfg['dq']['source']}.json")
        except s3.exceptions.NoSuchKey:
            source = None
        entry = next((e for e in index.values()
                      if e["kind"] == "source" and e["name"] == table), None)
        database = f"edp_{stage}_silver"
        keys_by_table[table] = cfg.get("keys", [])
        jobs.append((database, table, "silver", f"{database}.{table}", entry,
                     lineage_silver(cfg, source, stage)))
    if colour == "none":
        print("no live Gold colour: Gold tables are skipped")
    for entry in sorted((e for e in index.values() if e["kind"] == "model"),
                        key=lambda e: e["name"]):
        if colour == "none":
            break
        database = f"edp_{stage}_gold"
        physical = database if entry["name"] in FIXED_GOLD_MODELS else f"{database}_{colour}"
        jobs.append((database, entry["name"], "gold", f"{physical}.{entry['name']}", entry,
                     {"upstream": lineage_gold(entry, index, stage)}))
    try:
        for database, table, layer, physical, entry, lineage in jobs:
            name = f"{database}.{table}"
            if args.only and name not in args.only:
                continue
            try:
                df = spark.table(f"glue.{physical}")
                rows, profiles = profile_table(spark, df, table, keys_by_table.get(table, ()))
                columns = [(f.name, f.dataType.simpleString()) for f in df.schema.fields]
                context = build_context(
                    database=database, table=table, layer=layer, stage=stage, columns=columns,
                    row_count=rows, profiles=profiles, entry=entry, lineage=lineage,
                    extra={"physical_table": physical} if layer == "gold" else None)
                check_no_raw_values(context, {name: keys_by_table.get(table, ())})
                key = context_key(database, table)
                s3.put_object(Bucket=args.silver_bucket, Key=key,
                              Body=json.dumps(context, indent=2, default=str).encode(),
                              ContentType="application/json")
                print(f"wrote s3://{args.silver_bucket}/{key} ({rows} rows, "
                      f"{len(columns)} columns)")
            except Exception as err:  # noqa: BLE001 - go on with the other tables, fail at the end
                print(f"ERROR context {name}: {type(err).__name__}: {err}")
                failed.append(name)
    finally:
        spark.stop()
    if failed:
        raise SystemExit(f"context failed for: {', '.join(failed)}")


if __name__ == "__main__":
    main()
