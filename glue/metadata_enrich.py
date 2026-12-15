"""Draft descriptions and tags for each table with Amazon Nova Pro (Day 10, Task 2).

    --stage beta  [--only edp_beta_silver.orders,...]  [--prompt_version v1]
    [--out_prefix _metadata/drafts/]  [--force true]

A small Glue Python shell job (Python 3.9, so nothing newer than that below). For each context JSON
that metadata_context.py wrote to s3://<silver>/_metadata/context/ it:
  1. builds the fact sheet, what is sent to the model: names, types, dbt descriptions and tests,
     lineage, the listed common values of low-cardinality columns (values, not counts), and the
     profiling statistics as evidence: the table's row count and per column % empty, distinct count
     and min/max of numbers and dates (distinct close to the row count suggests a unique id). The
     change-detection hash covers the stable parts only, not the statistics, so a table whose rows
     grew is not sent again;
  2. skips the table if the draft already stored for it has the same fact sheet hash and prompt;
  3. asks Nova Pro for one JSON answer (prompts/enrich_v1.txt, the business areas pasted in);
  4. checks the answer: valid JSON, every column of the fact sheet and no other, the business area
     in config/metadata/business_areas.json, pii yes/no and a pii_kind from the list. If it is
     wrong, it asks once more and tells the model what was wrong;
  5. writes _metadata/drafts/<db>.<table>.json, or _metadata/rejected/<db>.<table>.json (the errors
     and the answers) if the second answer is wrong too, and goes on with the next table.
Nothing is written to the Glue Catalog. The role may invoke only the Nova Pro model and read and
write only _metadata/ in the Silver bucket (infra/stacks/lakehouse.py).

Accuracy rounds (Day 10 Task 4, scripts/score_enrichment.py): --out_prefix writes the drafts (and
the rejects, in rejected/ below it) somewhere else, _metadata/eval/round_N/, so a round never
touches the real drafts; --force sends every table again, ignoring the unchanged-table skip. From
prompt version v2 on, each fact sheet also carries the glossary of generic abbreviations
(config/metadata/glossary.json). Version v1 sends exactly what it always did. The job writes only
under _metadata/drafts/ or _metadata/eval/: never the review sheet, the review table or the context.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from datetime import datetime, timezone

ACCOUNT = "496744632397"
REGION = "us-east-1"
CONTEXT_PREFIX = "_metadata/context/"
DRAFTS_PREFIX = "_metadata/drafts/"
REJECTED_PREFIX = "_metadata/rejected/"
EVAL_PREFIX = "_metadata/eval/"  # accuracy rounds: _metadata/eval/round_N/
OUT_PREFIXES = (DRAFTS_PREFIX, EVAL_PREFIX)  # the only places the job may write
GLOSSARY_KEY = "_metadata/config/glossary.json"
GLOSSARY_FROM_VERSION = 2  # prompt versions v2, v3, ... add the glossary to the fact sheet
PROMPT_KEY = "_metadata/prompts/enrich_{version}.txt"
AREAS_KEY = "_metadata/config/business_areas.json"
PRICE_KEY = "_metadata/config/nova_pro_price.json"
MAX_TOKENS = 4000
LOW_CARDINALITY = 20  # the same limit as metadata_context.py; checked again before anything is sent
TOP_N = 5
VALUE_TYPES = ("tinyint", "smallint", "int", "bigint", "float", "double", "decimal", "date",
               "timestamp", "timestamp_ntz")
MAX_TABLE_DESCRIPTION = 700


# ---------- arguments ----------
def parse_args(argv):
    parser = argparse.ArgumentParser()
    parser.add_argument("--stage", required=True, choices=["beta", "gamma", "prod"])
    parser.add_argument("--silver_bucket", default=None)
    parser.add_argument("--prompt_version", default="v1")
    parser.add_argument("--only", default="", help="comma-separated database.table names")
    parser.add_argument("--out_prefix", default=DRAFTS_PREFIX,
                        help="where the drafts go: _metadata/drafts/ or below _metadata/eval/")
    parser.add_argument("--force", default="false", help="true: ignore the unchanged-table skip")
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
    """The job writes drafts only under _metadata/drafts/ or _metadata/eval/ (never next to the
    review sheet, the review table or the context). Raises ValueError for any other prefix."""
    if not prefix.endswith("/") or ".." in prefix or not prefix.startswith(OUT_PREFIXES):
        raise ValueError(f"--out_prefix {prefix!r} must end with / and be {DRAFTS_PREFIX} or "
                         f"below {EVAL_PREFIX}")
    return prefix


def uses_glossary(version: str) -> bool:
    """True for prompt versions v2 and later."""
    match = re.fullmatch(r"v(\d+)", version)
    return bool(match) and int(match.group(1)) >= GLOSSARY_FROM_VERSION


# ---------- the fact sheet ----------
def fact_sheet(context: dict, glossary: dict | None = None) -> dict:
    """What the model sees. Built from the context JSON, which already passed the no-raw-values
    guard; the low-cardinality rule is applied once more here, so a context file written by
    anything else still cannot send a long list of values."""
    columns = []
    for col in context["columns"]:
        profile = col.get("profile") or {}
        top = profile.get("top_values") or []
        values = []
        if top and (profile.get("distinct") or 0) <= LOW_CARDINALITY and len(top) <= TOP_N:
            values = sorted(str(v["value"]) for v in top)
        columns.append({
            "name": col["name"],
            "type": col["type"],
            "description": col.get("description") or "",
            "tests": [_test(t) for t in col.get("tests", [])],
            "common_values": values,
            "stats": column_stats(col["type"], profile),
        })
    sheet = {
        "table": context["table"],
        "layer": context["layer"],
        "description": context.get("description") or "",
        "owner": context.get("owner"),
        "lineage": context.get("lineage") or {},
        "tests": [_test(t) for t in context.get("tests", [])],
        "row_count": context.get("row_count"),
        "columns": columns,
    }
    if glossary:  # prompt v2 and later; v1 sends no such key, so its fact sheet hash is unchanged
        sheet["glossary"] = dict(sorted(glossary.items()))
    return sheet


def column_stats(type_: str, profile: dict) -> dict:
    """% empty and distinct count for every column; min and max only for numbers and dates (the
    context job writes no others, and a string column's would not be passed on here either)."""
    stats = {"empty_pct": profile.get("empty_pct"), "distinct": profile.get("distinct")}
    if type_.split("(")[0] in VALUE_TYPES:
        if profile.get("min") is not None:
            stats["min"] = profile["min"]
        if profile.get("max") is not None:
            stats["max"] = profile["max"]
    return stats


def _test(test: dict) -> dict:
    return {"name": test["name"], "args": test.get("args") or {}}


def stable_part(sheet: dict) -> dict:
    """The sheet without its statistics (row count, per column stats): what change detection
    compares. Statistics move with every load and say nothing new about what the table is."""
    stable = {k: v for k, v in sheet.items() if k != "row_count"}
    stable["columns"] = [{k: v for k, v in c.items() if k != "stats"} for c in sheet["columns"]]
    return stable


def fact_sheet_hash(sheet: dict) -> str:
    return hashlib.sha256(
        json.dumps(stable_part(sheet), sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def build_prompt(template: str, sheet: dict, areas: list, kinds: list) -> str:
    """Plain replace, not str.format: the template has braces of its own (the JSON example)."""
    return (template.replace("{business_areas}", " | ".join(areas))
            .replace("{pii_kinds}", ", ".join(kinds))
            .replace("{fact_sheet}", json.dumps(sheet, indent=2, sort_keys=True)))


# ---------- checking an answer ----------
def extract_json(text: str):
    """The answer as a Python object. A markdown fence around it is tolerated; anything else that
    is not JSON raises ValueError."""
    body = text.strip()
    fenced = re.match(r"^```(?:json)?\s*(.*?)\s*```$", body, re.S)
    if fenced:
        body = fenced.group(1)
    try:
        return json.loads(body)
    except ValueError as err:
        raise ValueError(f"the answer is not valid JSON ({err})") from err


def check_answer(answer, sheet: dict, areas: list, kinds: list) -> list:
    """The reasons the answer is not acceptable; an empty list means it is."""
    if not isinstance(answer, dict):
        return ["the answer must be one JSON object"]
    errors = []
    description = answer.get("table_description")
    if not isinstance(description, str) or not description.strip():
        errors.append("table_description is missing or empty")
    elif len(description) > MAX_TABLE_DESCRIPTION:
        errors.append(f"table_description is longer than {MAX_TABLE_DESCRIPTION} characters")
    area = answer.get("business_area")
    if area not in areas:
        errors.append(f"business_area {area!r} is not one of: {', '.join(areas)}")
    columns = answer.get("columns")
    if not isinstance(columns, list):
        return errors + ["columns must be a list with one entry per column"]
    wanted = [c["name"] for c in sheet["columns"]]
    seen = [c.get("name") if isinstance(c, dict) else None for c in columns]
    missing = [n for n in wanted if n not in seen]
    extra = [n for n in seen if n not in wanted]
    duplicated = sorted({n for n in seen if seen.count(n) > 1 and n in wanted})
    if missing:
        errors.append(f"missing columns: {', '.join(missing)}")
    if extra:
        errors.append(f"columns not in the fact sheet: {', '.join(str(n) for n in extra)}")
    if duplicated:
        errors.append(f"columns listed twice: {', '.join(duplicated)}")
    for col in columns:
        if not isinstance(col, dict) or col.get("name") not in wanted:
            continue
        name = col["name"]
        if not isinstance(col.get("description"), str) or not col["description"].strip():
            errors.append(f"{name}: description is missing or empty")
        pii, kind = col.get("pii"), col.get("pii_kind")
        if pii not in ("yes", "no"):
            errors.append(f"{name}: pii must be \"yes\" or \"no\", not {pii!r}")
        elif pii == "yes" and kind not in kinds:
            errors.append(f"{name}: pii_kind must be one of {', '.join(kinds)} when pii is yes")
        elif pii == "no" and kind is not None:
            errors.append(f"{name}: pii_kind must be null when pii is no")
    return errors


def feedback(errors: list) -> str:
    listed = "\n".join(f"- {e}" for e in errors)
    return ("Your answer was rejected for these reasons:\n" + listed +
            "\nAnswer again with the corrected JSON object only, covering every column.")


# ---------- Bedrock ----------
def ask(bedrock, model_id: str, messages: list) -> tuple:
    """(text, input tokens, output tokens) of one Converse call at temperature 0."""
    response = bedrock.converse(
        modelId=model_id,
        messages=messages,
        inferenceConfig={"maxTokens": MAX_TOKENS, "temperature": 0},
    )
    text = "".join(part.get("text", "") for part in response["output"]["message"]["content"])
    usage = response.get("usage", {})
    return text, int(usage.get("inputTokens", 0)), int(usage.get("outputTokens", 0))


def cost_usd(tokens_in: int, tokens_out: int, price: dict) -> float:
    return round(tokens_in / 1000 * price["usd_per_1k_input_tokens"]
                 + tokens_out / 1000 * price["usd_per_1k_output_tokens"], 6)


def enrich_table(bedrock, model_id, template, sheet, areas, kinds):
    """One table: ask, check, ask once more if the check fails. Returns
    (answer or None, errors per attempt, raw answers, input tokens, output tokens)."""
    prompt = build_prompt(template, sheet, areas, kinds)
    messages = [{"role": "user", "content": [{"text": prompt}]}]
    attempts, raws, tokens_in, tokens_out = [], [], 0, 0
    for attempt in range(2):
        text, used_in, used_out = ask(bedrock, model_id, messages)
        tokens_in, tokens_out = tokens_in + used_in, tokens_out + used_out
        raws.append(text)
        try:
            answer = extract_json(text)
            errors = check_answer(answer, sheet, areas, kinds)
        except ValueError as err:
            answer, errors = None, [str(err)]
        attempts.append(errors)
        if not errors:
            return answer, attempts, raws, tokens_in, tokens_out
        if attempt == 0:
            messages += [{"role": "assistant", "content": [{"text": text}]},
                         {"role": "user", "content": [{"text": feedback(errors)}]}]
    return None, attempts, raws, tokens_in, tokens_out


# ---------- the drafts ----------
def draft_key(table: str, prefix: str = DRAFTS_PREFIX) -> str:
    return f"{prefix}{table}.json"


def rejected_key(table: str, prefix: str = DRAFTS_PREFIX) -> str:
    """The real drafts keep their own rejected folder; a round's rejects sit below the round."""
    folder = REJECTED_PREFIX if prefix == DRAFTS_PREFIX else f"{prefix}rejected/"
    return f"{folder}{table}.json"


def now_text(now=None) -> str:
    # timezone.utc, not datetime.UTC: this runs on Python 3.9
    return (now or datetime.now(timezone.utc)).strftime("%Y-%m-%dT%H:%M:%SZ")  # noqa: UP017


def build_draft(context, sheet, digest, answer, version, model_id, attempts, usage, now=None):
    by_name = {c["name"]: c for c in answer["columns"]}
    return {
        "table": context["table"],
        "database": context["database"],
        "name": context["name"],
        "layer": context["layer"],
        "status": "draft",
        "fact_sheet_hash": digest,
        "prompt_version": version,
        "model_id": model_id,
        "generated_at": now_text(now),
        "table_description": answer["table_description"].strip(),
        "business_area": answer["business_area"],
        "columns": [
            {"name": c["name"], "description": by_name[c["name"]]["description"].strip(),
             "pii": by_name[c["name"]]["pii"], "pii_kind": by_name[c["name"]]["pii_kind"]}
            for c in sheet["columns"]
        ],
        "attempts": len(attempts),
        "usage": usage,
    }


def unchanged(existing, digest: str, version: str) -> bool:
    return bool(existing) and existing.get("fact_sheet_hash") == digest and (
        existing.get("prompt_version") == version)


# ---------- S3 helpers ----------
def read_text(s3, bucket, key):
    return s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode()


def read_json_or_none(s3, bucket, key):
    try:
        return json.loads(read_text(s3, bucket, key))
    except s3.exceptions.NoSuchKey:
        return None


def write_json(s3, bucket, key, body):
    s3.put_object(Bucket=bucket, Key=key, ContentType="application/json",
                  Body=json.dumps(body, indent=2).encode())


def list_contexts(s3, bucket) -> list:
    names = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket,
                                                              Prefix=CONTEXT_PREFIX):
        for obj in page.get("Contents", []):
            name = obj["Key"][len(CONTEXT_PREFIX):]
            if name.endswith(".json") and "/" not in name:
                names.append(name[:-len(".json")])
    return sorted(names)


def run(s3, bedrock, args, now=None) -> dict:
    """The whole job against an S3 client and a Bedrock client; returns a summary."""
    bucket = args.silver_bucket
    template = read_text(s3, bucket, PROMPT_KEY.format(version=args.prompt_version))
    config = json.loads(read_text(s3, bucket, AREAS_KEY))
    price = json.loads(read_text(s3, bucket, PRICE_KEY))
    areas, kinds, model_id = config["business_areas"], config["pii_kinds"], price["model_id"]
    out_prefix = check_out_prefix(getattr(args, "out_prefix", DRAFTS_PREFIX))
    force = bool(getattr(args, "force", False))
    glossary = (json.loads(read_text(s3, bucket, GLOSSARY_KEY))["abbreviations"]
                if uses_glossary(args.prompt_version) else None)
    summary = {"drafted": [], "skipped": [], "rejected": [], "errors": [], "input_tokens": 0,
               "output_tokens": 0, "cost_usd": 0.0}
    tables = list_contexts(s3, bucket)
    if args.only:
        tables = [t for t in tables if t in args.only]
    for table in tables:
        try:
            context = json.loads(read_text(s3, bucket, f"{CONTEXT_PREFIX}{table}.json"))
            sheet = fact_sheet(context, glossary)
            digest = fact_sheet_hash(sheet)
            if not force and unchanged(
                    read_json_or_none(s3, bucket, draft_key(table, out_prefix)), digest,
                    args.prompt_version):
                summary["skipped"].append(table)
                print(f"skip {table}: fact sheet unchanged")
                continue
            answer, attempts, raws, tokens_in, tokens_out = enrich_table(
                bedrock, model_id, template, sheet, areas, kinds)
            usage = {"input_tokens": tokens_in, "output_tokens": tokens_out,
                     "cost_usd": cost_usd(tokens_in, tokens_out, price)}
            summary["input_tokens"] += tokens_in
            summary["output_tokens"] += tokens_out
            summary["cost_usd"] = round(summary["cost_usd"] + usage["cost_usd"], 6)
            if answer is None:
                write_json(s3, bucket, rejected_key(table, out_prefix), {
                    "table": context["table"], "fact_sheet_hash": digest,
                    "prompt_version": args.prompt_version, "generated_at": now_text(now),
                    "errors": attempts, "answers": raws, "usage": usage})
                summary["rejected"].append(table)
                print(f"REJECTED {table}: {attempts[-1]}")
                continue
            write_json(s3, bucket, draft_key(table, out_prefix), build_draft(
                context, sheet, digest, answer, args.prompt_version, model_id, attempts, usage,
                now))
            summary["drafted"].append(table)
            print(f"draft {table}: {len(attempts)} call(s), {tokens_in} in, {tokens_out} out, "
                  f"${usage['cost_usd']}")
        except Exception as err:  # noqa: BLE001 - go on with the other tables, fail at the end
            summary["errors"].append(f"{table}: {type(err).__name__}: {err}")
            print(f"ERROR {table}: {type(err).__name__}: {err}")
    print("summary " + json.dumps(summary))
    return summary


def main(argv=None):
    import boto3
    from botocore.config import Config

    args = parse_args(sys.argv[1:] if argv is None else argv)
    s3 = boto3.client("s3")
    bedrock = boto3.client(
        "bedrock-runtime", region_name=REGION,
        config=Config(retries={"max_attempts": 8, "mode": "adaptive"}, read_timeout=120))
    summary = run(s3, bedrock, args)
    if summary["errors"]:
        raise SystemExit(f"{len(summary['errors'])} table(s) failed: {summary['errors'][0]}")


if __name__ == "__main__":
    main()
