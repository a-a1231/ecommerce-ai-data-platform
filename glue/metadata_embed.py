"""Embed one profile text per documented table with Titan Text Embeddings V2 (Day 10, Task 5).

    --stage beta  [--only edp_beta_silver.orders,...]  [--force true]
    [--out_prefix _metadata/embeddings/]

A small Glue Python shell job (Python 3.9, so nothing newer than that below). The tables are the
ones metadata_context.py wrote a context file for (s3://<silver>/_metadata/context/), the 21
documented tables. For each one it builds ONE profile text from the approved text only, the text
the review put in the Glue Catalog:
  - Silver: the table in edp_<stage>_silver (description, business_area parameter, column comments);
  - Gold: the live colour table behind the view (edp_<stage>_gold_blue or _green, found from the
    view's own definition, as dbt/gold_colour.py does), because dbt's persist_docs writes the text
    there and the views carry none. A Gold table that is not a view (dq_daily, dq_history) is read
    where it is. The profile is named by the VIEW name, edp_<stage>_gold.<model>, never by the
    colour database.
The profile is: table name, layer, business area, table description, every column with its
comment. No data values, no types, no statistics. A table whose description, business area (one of
config/metadata/business_areas.json) or any column comment is missing is not embedded, because
that text is not approved (a Silver load wipes it until the metadata publish job puts it back); it
is listed, its older line is kept, and the job ends with an error.
Each profile is embedded with the model in config/metadata/embedding.json (1024 dims, normalized)
and written to _metadata/embeddings/profiles.jsonl, one line per table:
    {id, layer, business_area, text, vector, fingerprint, model, dims}
A table is embedded again only when its fingerprint (sha256 of model, dims, normalize and text)
changed; --force true embeds every table again. The job writes only under _metadata/embeddings/
(--out_prefix is checked like enrich's) and only reads the catalog: it creates and changes nothing
there. The role may invoke only the Titan model (infra/stacks/lakehouse.py).
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import math
import re
import sys
import time

ACCOUNT = "496744632397"
REGION = "us-east-1"
CONTEXT_PREFIX = "_metadata/context/"
EMBED_PREFIX = "_metadata/embeddings/"  # the only place the job may write
PROFILES_NAME = "profiles.jsonl"
CONFIG_KEY = "_metadata/config/embedding.json"
AREAS_KEY = "_metadata/config/business_areas.json"
RETRY_CODES = {"ThrottlingException", "ModelTimeoutException", "ServiceUnavailableException",
               "InternalServerException", "ModelNotReadyException"}
CALL_TRIES = 6  # one call is tried this often (2, 4, 8, ... seconds between)
NORM_TOLERANCE = 0.01  # a normalized vector has length 1


class ProfileError(Exception):
    """A table whose approved text cannot be read or is not complete."""


# ---------- arguments ----------
def parse_args(argv):
    parser = argparse.ArgumentParser()
    parser.add_argument("--stage", required=True, choices=["beta", "gamma", "prod"])
    parser.add_argument("--silver_bucket", default=None)
    parser.add_argument("--only", default="", help="comma-separated database.table names")
    parser.add_argument("--force", default="false", help="true: embed every table again")
    parser.add_argument("--out_prefix", default=EMBED_PREFIX,
                        help=f"where profiles.jsonl goes: {EMBED_PREFIX} or below it")
    args, _ = parser.parse_known_args(argv)  # Glue adds its own arguments
    args.silver_bucket = args.silver_bucket or f"edp-{args.stage}-silver-{ACCOUNT}"
    args.only = [t.strip() for t in args.only.split(",") if t.strip()]
    args.force = str(args.force).lower() in ("true", "1", "yes")
    try:
        check_out_prefix(args.out_prefix)
    except ValueError as err:
        parser.error(str(err))
    return args


def check_out_prefix(prefix: str) -> str:
    """The job writes only under _metadata/embeddings/ (never next to the review sheet, the drafts
    or the context). Raises ValueError for any other prefix."""
    if not prefix.endswith("/") or ".." in prefix or not prefix.startswith(EMBED_PREFIX):
        raise ValueError(f"--out_prefix {prefix!r} must end with / and be {EMBED_PREFIX} or "
                         f"below it")
    return prefix


# ---------- the approved text ----------
def split_name(name: str) -> tuple:
    database, _, table = name.partition(".")
    if not database or not table:
        raise ProfileError(f"{name!r} is not database.table")
    return database, table


def layer_of(database: str, stage: str) -> str:
    for layer in ("silver", "gold"):
        if database == f"edp_{stage}_{layer}":
            return layer
    raise ProfileError(f"{database} is not a silver or gold database of stage {stage}")


def view_colour(view_text, database: str):
    """The colour ("blue" or "green") a Presto/Athena view selects from, or None. The same rule as
    dbt/gold_colour.py (tests/test_metadata_embed.py checks they agree)."""
    if not view_text:
        return None
    text = view_text
    match = re.search(r"/\* Presto View: (.*?) \*/", view_text, re.S)
    if match:  # Athena stores the SQL base64-encoded inside a JSON document
        text = json.loads(base64.b64decode(match.group(1))).get("originalSql", "")
    found = re.findall(rf"{re.escape(database)}_(blue|green)\b", text)
    return found[0] if found else None


def text_source(glue, name: str, stage: str) -> dict:
    """The Glue table that holds the approved text of `name`: itself, or for a Gold view the colour
    table behind it."""
    database, table = split_name(name)
    layer_of(database, stage)
    try:
        entry = glue.get_table(DatabaseName=database, Name=table)["Table"]
    except Exception as err:  # noqa: BLE001 - a missing table is that table's error only
        raise ProfileError(
            f"{name}: cannot read it from the catalog ({type(err).__name__})") from err
    if entry.get("TableType") != "VIRTUAL_VIEW":
        return entry
    colour = view_colour(entry.get("ViewOriginalText"), database)
    if colour is None:
        raise ProfileError(f"{name}: a view, but no blue or green table behind it was found")
    try:
        return glue.get_table(DatabaseName=f"{database}_{colour}", Name=table)["Table"]
    except Exception as err:  # noqa: BLE001
        raise ProfileError(f"{name}: cannot read {database}_{colour}.{table} "
                           f"({type(err).__name__})") from err


def one_line(text) -> str:
    return " ".join(str(text or "").split())


def approved_parts(entry: dict, name: str, areas: list) -> dict:
    """{business_area, description, columns: [(name, comment)]}, or ProfileError listing what is
    missing."""
    missing = []
    area = one_line((entry.get("Parameters") or {}).get("business_area"))
    if area not in areas:
        missing.append(f"business_area {area!r}" if area else "business_area")
    description = one_line(entry.get("Description"))
    if not description:
        missing.append("table description")
    descriptor = entry.get("StorageDescriptor") or {}
    columns = []
    for col in list(descriptor.get("Columns") or []) + list(entry.get("PartitionKeys") or []):
        comment = one_line(col.get("Comment"))
        if not comment:
            missing.append(f"comment of column {col['Name']}")
        columns.append((col["Name"], comment))
    if not columns:
        missing.append("columns")
    if missing:
        raise ProfileError(f"{name}: not approved text yet, missing: " + ", ".join(missing))
    return {"business_area": area, "description": description, "columns": columns}


def profile_text(name: str, layer: str, parts: dict) -> str:
    """Table name, layer, business area, description, every column and its comment. Nothing else."""
    lines = [f"Table: {name}", f"Layer: {layer}", f"Business area: {parts['business_area']}",
             f"Description: {parts['description']}", "Columns:"]
    lines += [f"- {column}: {comment}" for column, comment in parts["columns"]]
    return "\n".join(lines)


def fingerprint(text: str, config: dict) -> str:
    body = {"model": config["model_id"], "dims": config["dims"],
            "normalize": config["normalize"], "text": text}
    return hashlib.sha256(json.dumps(body, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


# ---------- the model ----------
def invoke_with_backoff(bedrock, sleep=time.sleep, **request):
    """bedrock.invoke_model, tried again after a throttle or a timeout. Any other error, and the
    last failure, is raised."""
    for attempt in range(CALL_TRIES):
        try:
            return bedrock.invoke_model(**request)
        except Exception as err:  # noqa: BLE001 - botocore's ClientError carries the code
            code = getattr(err, "response", {}).get("Error", {}).get("Code")
            if code not in RETRY_CODES or attempt == CALL_TRIES - 1:
                raise
            sleep(2 ** (attempt + 1))


def embed(bedrock, config: dict, text: str, sleep=time.sleep) -> tuple:
    """(vector, input_tokens). Checks the length and, when normalized, that the length is 1."""
    request = {"inputText": text, "dimensions": config["dims"], "normalize": config["normalize"]}
    response = invoke_with_backoff(
        bedrock, sleep=sleep, modelId=config["model_id"], contentType="application/json",
        accept="application/json", body=json.dumps(request))
    answer = json.loads(response["body"].read())
    vector = answer.get("embedding")
    if not isinstance(vector, list) or len(vector) != config["dims"]:
        raise ProfileError(f"the model returned {len(vector) if isinstance(vector, list) else 0} "
                           f"numbers, not {config['dims']}")
    if config["normalize"]:
        norm = math.sqrt(sum(x * x for x in vector))
        if abs(norm - 1.0) > NORM_TOLERANCE:
            raise ProfileError(f"the vector is not normalized (length {norm:.4f})")
    return vector, int(answer.get("inputTextTokenCount") or 0)


def cost_usd(tokens: int, config: dict) -> float:
    return round(tokens / 1000 * config["usd_per_1k_input_tokens"], 8)


# ---------- S3 ----------
def read_json(s3, bucket, key):
    return json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8"))


def read_text_or_none(s3, bucket, key):
    try:
        return s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
    except s3.exceptions.NoSuchKey:
        return None


def list_contexts(s3, bucket) -> list:
    names = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket,
                                                              Prefix=CONTEXT_PREFIX):
        for obj in page.get("Contents", []):
            name = obj["Key"][len(CONTEXT_PREFIX):]
            if name.endswith(".json") and "/" not in name:
                names.append(name[:-len(".json")])
    return sorted(names)


def parse_profiles(text) -> dict:
    """id -> record, from the lines of profiles.jsonl (none if there is no file yet)."""
    records = {}
    for line in (text or "").splitlines():
        if line.strip():
            record = json.loads(line)
            records[record["id"]] = record
    return records


def dump_profiles(records: dict) -> str:
    return "".join(json.dumps(records[key], ensure_ascii=False, separators=(",", ":")) + "\n"
                   for key in sorted(records))


def put_profiles(s3, bucket, prefix, body: str) -> str:
    key = check_out_prefix(prefix) + PROFILES_NAME
    s3.put_object(Bucket=bucket, Key=key, Body=body.encode("utf-8"),
                  ContentType="application/x-ndjson")
    return key


# ---------- the run ----------
def run(s3, glue, bedrock, args, sleep=time.sleep) -> dict:
    bucket = args.silver_bucket
    config = read_json(s3, bucket, CONFIG_KEY)
    areas = read_json(s3, bucket, AREAS_KEY)["business_areas"]
    names = list_contexts(s3, bucket)
    if args.only:
        unknown = [n for n in args.only if n not in names]
        if unknown:
            raise SystemExit(f"no context file for: {', '.join(unknown)}")
        names = [n for n in names if n in args.only]
    key = check_out_prefix(args.out_prefix) + PROFILES_NAME
    old_text = read_text_or_none(s3, bucket, key)
    records = parse_profiles(old_text)
    removed = []
    if not args.only:  # a table that no longer has a context file leaves the file
        removed = sorted(set(records) - set(names))
        for name in removed:
            del records[name]

    summary = {"embedded": [], "skipped": [], "errors": {}, "removed": removed,
               "input_tokens": 0, "cost_usd": 0.0, "model": config["model_id"],
               "dims": config["dims"], "written": None}
    for name in names:
        try:
            database, _ = split_name(name)
            layer = layer_of(database, args.stage)
            parts = approved_parts(text_source(glue, name, args.stage), name, areas)
            text = profile_text(name, layer, parts)
            digest = fingerprint(text, config)
            if not args.force and name in records and records[name]["fingerprint"] == digest:
                summary["skipped"].append(name)
                continue
            vector, tokens = embed(bedrock, config, text, sleep=sleep)
        except ProfileError as err:
            summary["errors"][name] = str(err)  # the table's older line, if any, stays
            continue
        records[name] = {"id": name, "layer": layer, "business_area": parts["business_area"],
                         "text": text, "vector": vector, "fingerprint": digest,
                         "model": config["model_id"], "dims": config["dims"]}
        summary["embedded"].append(name)
        summary["input_tokens"] += tokens
    summary["cost_usd"] = cost_usd(summary["input_tokens"], config)

    body = dump_profiles(records)
    if body != (old_text or ""):
        summary["written"] = f"s3://{bucket}/{put_profiles(s3, bucket, args.out_prefix, body)}"
    summary["lines"] = len(records)
    return summary


def main(argv=None):
    import boto3
    from botocore.config import Config

    args = parse_args(sys.argv[1:] if argv is None else argv)
    s3 = boto3.client("s3")
    glue = boto3.client("glue", region_name=REGION)
    bedrock = boto3.client(
        "bedrock-runtime", region_name=REGION,
        config=Config(retries={"max_attempts": 8, "mode": "adaptive"}, read_timeout=120))
    summary = run(s3, glue, bedrock, args)
    print("summary " + json.dumps(summary, sort_keys=True))
    if summary["errors"]:
        first = next(iter(summary["errors"].values()))
        raise SystemExit(f"{len(summary['errors'])} table(s) not embedded: {first}")


if __name__ == "__main__":
    main()
