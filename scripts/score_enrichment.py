"""Score the model's table drafts against the reviewed labels (Day 10, Task 4).

    .venv/bin/python scripts/score_enrichment.py [--round 1] [--sheet review/metadata_review.csv]
                                                 [--bucket edp-beta-silver-<account>]
                                                 [--out-dir docs/numbers]
                                                 [--judge-model amazon.nova-pro-v1:0]

Labels are the final_* columns of the review sheet (the human's answers, 269 rows). Round 1 scores
the draft_* columns of the same sheet: the drafts the reviewer saw. Round N (N >= 2) scores the
drafts the enrich job wrote to s3://<silver>/_metadata/eval/round_N/ (glue/metadata_enrich.py
--out_prefix). Three scores:
  business_area  exact match, on the table rows
  pii            exact match on the column rows: pii yes/no AND pii_kind (the yes/no alone is
                 reported too)
  description    every row: the draft equal to the approved text is correct; otherwise the judge
                 (--judge-model, default Amazon Nova Pro, temperature 0) is asked whether the draft
                 means the same as the approved text; "strict" counts only identical drafts
A table or column the round has no draft for counts as wrong in all three. Writes
<out-dir>/p3-accuracy-round_N.csv (one line per row) and .md (the summary), prints the summary and
10 judge verdicts (5 "same meaning", 5 "different") for a spot check. Needs AWS credentials only to
call the judge (and to read the drafts for N >= 2). Only Amazon Nova models with a price file in
config/metadata/ can judge.
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ACCOUNT = "496744632397"
SHEET = ROOT / "review" / "metadata_review.csv"
META = ROOT / "config" / "metadata"
DEFAULT_JUDGE = "amazon.nova-pro-v1:0"
JUDGE_PRICE_FILES = {  # the models that may judge, and where their price is
    "amazon.nova-pro-v1:0": META / "nova_pro_price.json",
    "amazon.nova-lite-v1:0": META / "nova_lite_price.json",
}
OUT_DIR = ROOT / "docs" / "numbers"
EVAL_PREFIX = "_metadata/eval/round_{n}/"
MAX_TOKENS = 300

JUDGE_PROMPT = """You compare two descriptions of one column or table in an e-commerce data catalog.

Table: {table}
Column: {column}

DRAFT (written by a model): {draft}
APPROVED (written by a person): {final}

Does the DRAFT mean the same as the APPROVED text? Answer true when it says the same thing, even \
in different words, and false when it says something different, leaves out what the approved text \
says, or is wrong.

Answer false too when the DRAFT states facts about the data (a current value, a count, "all \
empty", "always empty", "often empty", "constant", a percentage) that the APPROVED text does not \
state, even if the rest means the same: such a fact describes today's rows, not what the column \
is.

Answer with ONE JSON object and nothing else:
{{"same_meaning": true or false, "reason": "one short sentence"}}"""

RESULT_FIELDS = [
    "table", "column", "level", "flag", "decision",
    "draft_description", "final_description", "description_correct", "description_method",
    "judge_reason",
    "draft_business_area", "final_business_area", "business_area_correct",
    "draft_pii", "final_pii", "draft_pii_kind", "final_pii_kind", "pii_flag_correct",
    "pii_correct",
]


# ---------- the drafts being scored ----------
def sheet_drafts(rows: list) -> dict:
    """Round 1: the draft_* columns of the sheet, as {(table, column): fields}."""
    return {(r["table"], r["column"]): {
        "description": r["draft_description"], "business_area": r["draft_business_area"],
        "pii": r["draft_pii"], "pii_kind": r["draft_pii_kind"]} for r in rows}


def round_drafts(draft_files: list) -> dict:
    """Round N: the draft JSON files the enrich job wrote, as {(table, column): fields}."""
    found = {}
    for draft in draft_files:
        table = draft["table"]
        found[(table, "")] = {"description": draft["table_description"],
                              "business_area": draft["business_area"], "pii": "", "pii_kind": ""}
        for col in draft["columns"]:
            found[(table, col["name"])] = {
                "description": col["description"], "business_area": "",
                "pii": col["pii"], "pii_kind": col.get("pii_kind") or ""}
    return found


def read_round(s3, bucket: str, number: int) -> list:
    prefix = EVAL_PREFIX.format(n=number)
    files = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            name = obj["Key"][len(prefix):]
            if name.endswith(".json") and "/" not in name:  # not rejected/
                body = s3.get_object(Bucket=bucket, Key=obj["Key"])["Body"].read()
                files.append(json.loads(body))
    return files


# ---------- the judge ----------
def judge_price(model_id: str) -> dict:
    """The price file of an allowed judge model; ValueError for any other model."""
    if model_id not in JUDGE_PRICE_FILES:
        raise ValueError(f"{model_id!r} cannot judge; use one of {sorted(JUDGE_PRICE_FILES)}")
    return json.loads(JUDGE_PRICE_FILES[model_id].read_text())



def parse_verdict(text: str):
    """(same_meaning, reason) from the judge's answer; ValueError if it is not the asked JSON."""
    body = text.strip()
    fenced = re.match(r"^```(?:json)?\s*(.*?)\s*```$", body, re.S)
    if fenced:
        body = fenced.group(1)
    answer = json.loads(body)
    if not isinstance(answer, dict) or not isinstance(answer.get("same_meaning"), bool):
        raise ValueError("same_meaning must be true or false")
    return answer["same_meaning"], str(answer.get("reason", "")).strip()


RETRY_CODES = {"ThrottlingException", "ModelTimeoutException", "ServiceUnavailableException",
               "InternalServerException", "ModelNotReadyException"}
CALL_TRIES = 6  # one call is tried this often (2, 4, 8, ... seconds between) before the row fails


def converse_with_backoff(bedrock, sleep=time.sleep, **request):
    """bedrock.converse, tried again after a throttle or a timeout. Any other error, and the last
    failure, is raised."""
    for attempt in range(CALL_TRIES):
        try:
            return bedrock.converse(**request)
        except Exception as err:  # noqa: BLE001 - botocore's ClientError carries the code
            code = getattr(err, "response", {}).get("Error", {}).get("Code")
            if code not in RETRY_CODES or attempt == CALL_TRIES - 1:
                raise
            sleep(2 ** (attempt + 1))


def judge(bedrock, model_id: str, table: str, column: str, draft: str, final: str,
          sleep=time.sleep) -> dict:
    """One verdict: {"same": bool | None, "reason", "calls", "input_tokens", "output_tokens"}.
    A second call is made if the first answer is not the asked JSON; if that fails too, or the
    call itself keeps failing, "same" is None and the row counts as wrong (the run goes on)."""
    prompt = JUDGE_PROMPT.format(table=table, column=column or "(the table itself)",
                                 draft=draft, final=final)
    result = {"same": None, "reason": "", "calls": 0, "input_tokens": 0, "output_tokens": 0}
    for _ in range(2):
        try:
            response = converse_with_backoff(
                bedrock, sleep=sleep, modelId=model_id,
                messages=[{"role": "user", "content": [{"text": prompt}]}],
                inferenceConfig={"maxTokens": MAX_TOKENS, "temperature": 0})
        except Exception as err:  # noqa: BLE001 - one row must not lose the whole run
            code = getattr(err, "response", {}).get("Error", {}).get("Code") or type(err).__name__
            result["reason"] = f"judge call failed: {code}"
            return result
        text = "".join(p.get("text", "") for p in response["output"]["message"]["content"])
        usage = response.get("usage", {})
        result["calls"] += 1
        result["input_tokens"] += int(usage.get("inputTokens", 0))
        result["output_tokens"] += int(usage.get("outputTokens", 0))
        try:
            result["same"], result["reason"] = parse_verdict(text)
            return result
        except ValueError as err:  # json.JSONDecodeError is one
            result["reason"] = f"unusable answer: {err}"
    return result


# ---------- the scores ----------
def score(rows: list, drafts: dict, judge_fn, judge_model: str = DEFAULT_JUDGE) -> tuple:
    """(per-row results, summary). judge_fn(table, column, draft, final) -> the judge() dict;
    judge_model only names the model (and its price) in the summary."""
    results, usage = [], {"calls": 0, "input_tokens": 0, "output_tokens": 0}
    for number, r in enumerate(rows, start=1):
        if number % 50 == 0:
            print(f"scored {number}/{len(rows)} rows, {usage['calls']} judge calls",
                  file=sys.stderr, flush=True)
        key = (r["table"], r["column"])
        table_row = r["column"] == ""
        d = drafts.get(key)
        out = {
            "table": r["table"], "column": r["column"], "level": "table" if table_row else "column",
            "flag": r["flag"], "decision": r["decision"],
            "draft_description": d["description"] if d else "",
            "final_description": r["final_description"],
            "draft_business_area": d["business_area"] if d else "",
            "final_business_area": r["final_business_area"],
            "draft_pii": d["pii"] if d else "", "final_pii": r["final_pii"],
            "draft_pii_kind": d["pii_kind"] if d else "", "final_pii_kind": r["final_pii_kind"],
            "judge_reason": "", "business_area_correct": "", "pii_flag_correct": "",
            "pii_correct": "",
        }
        if d is None:
            out.update(description_correct="no", description_method="missing")
            if table_row:
                out["business_area_correct"] = "no"
            else:
                out.update(pii_flag_correct="no", pii_correct="no")
        else:
            if d["description"].strip() == r["final_description"].strip():
                out.update(description_correct="yes", description_method="identical")
            else:
                verdict = judge_fn(r["table"], r["column"], d["description"],
                                   r["final_description"])
                for k in usage:
                    usage[k] += verdict[k]
                method = "judge" if verdict["same"] is not None else "judge-error"
                out.update(description_correct="yes" if verdict["same"] else "no",
                           description_method=method, judge_reason=verdict["reason"])
            if table_row:
                out["business_area_correct"] = yes_no(
                    d["business_area"] == r["final_business_area"])
            else:
                flag_ok = d["pii"] == r["final_pii"]
                kind_ok = (d["pii_kind"] or "") == (r["final_pii_kind"] or "")
                out["pii_flag_correct"] = yes_no(flag_ok)
                out["pii_correct"] = yes_no(flag_ok and kind_ok)
        results.append(out)
    return results, summarise(results, usage, judge_model)


def yes_no(value: bool) -> str:
    return "yes" if value else "no"


def ratio(results: list, field: str, level: str | None = None) -> tuple:
    chosen = [r[field] for r in results if r[field] and (level is None or r["level"] == level)]
    right = sum(1 for v in chosen if v == "yes")
    return right, len(chosen)


def ratio_identical(results: list) -> tuple:
    """The description score without the judge: only a draft equal to the approved text counts."""
    return (sum(1 for r in results if r["description_method"] == "identical"), len(results))


def summarise(results: list, usage: dict, judge_model: str = DEFAULT_JUDGE) -> dict:
    price = judge_price(judge_model)
    cost = round(usage["input_tokens"] / 1000 * price["usd_per_1k_input_tokens"]
                 + usage["output_tokens"] / 1000 * price["usd_per_1k_output_tokens"], 6)
    methods = {}
    for r in results:
        methods[r["description_method"]] = methods.get(r["description_method"], 0) + 1
    return {
        "rows": len(results),
        "business_area": ratio(results, "business_area_correct"),
        "pii": ratio(results, "pii_correct"),
        "pii_flag_only": ratio(results, "pii_flag_correct"),
        "description": ratio(results, "description_correct"),
        "description_strict": ratio_identical(results),
        "description_methods": methods,
        "judge_calls": usage["calls"], "judge_input_tokens": usage["input_tokens"],
        "judge_output_tokens": usage["output_tokens"], "judge_model": price["model_id"],
        "judge_cost_usd": cost,
    }


def pct(pair: tuple) -> str:
    right, total = pair
    return f"{right}/{total} = {100 * right / total:.1f}%" if total else "n/a"


def summary_text(number: int, summary: dict) -> str:
    lines = [
        f"# Enrichment accuracy, round {number}", "",
        f"{summary['rows']} labelled rows (final_* of review/metadata_review.csv).", "",
        "| Score | Result |", "|---|---|",
        f"| business_area (table rows, exact) | {pct(summary['business_area'])} |",
        f"| pii yes/no and pii_kind (column rows, exact) | {pct(summary['pii'])} |",
        f"| pii yes/no only (for information) | {pct(summary['pii_flag_only'])} |",
        f"| description (identical, or the judge says same meaning) | "
        f"{pct(summary['description'])} |",
        f"| description, strict (identical to the approved text only) | "
        f"{pct(summary['description_strict'])} |", "",
        f"Descriptions by method: {summary['description_methods']}.",
        f"Judge: {summary['judge_model']}, {summary['judge_calls']} calls, "
        f"{summary['judge_input_tokens']} input and {summary['judge_output_tokens']} output "
        f"tokens, about ${summary['judge_cost_usd']:.6f}.", "",
    ]
    return "\n".join(lines)


def spot_check(results: list, per_side: int = 5) -> list:
    """Up to 5 judged rows the judge called the same and up to 5 it called different."""
    judged = [r for r in results if r["description_method"] == "judge"]
    yes = [r for r in judged if r["description_correct"] == "yes"][:per_side]
    no = [r for r in judged if r["description_correct"] == "no"][:per_side]
    return yes + no


def verdict_text(r: dict) -> str:
    where = r["table"] + (f".{r['column']}" if r["column"] else " (table)")
    return (f"[{'SAME' if r['description_correct'] == 'yes' else 'DIFFERENT'}] {where}\n"
            f"    draft:    {r['draft_description']}\n    approved: {r['final_description']}\n"
            f"    judge:    {r['judge_reason']}")


# ---------- files and the command ----------
def read_sheet(path: Path) -> list:
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def write_results(results: list, summary: dict, number: int, out_dir: Path) -> tuple:
    out_dir.mkdir(parents=True, exist_ok=True)
    csv_path = out_dir / f"p3-accuracy-round_{number}.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=RESULT_FIELDS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(results)
    md_path = out_dir / f"p3-accuracy-round_{number}.md"
    md_path.write_text(summary_text(number, summary), encoding="utf-8")
    return csv_path, md_path


def main(argv=None) -> int:
    import boto3
    from botocore.config import Config

    parser = argparse.ArgumentParser()
    parser.add_argument("--round", type=int, default=1, dest="number")
    parser.add_argument("--sheet", type=Path, default=SHEET)
    parser.add_argument("--bucket", default=f"edp-beta-silver-{ACCOUNT}")
    parser.add_argument("--out-dir", type=Path, default=OUT_DIR)
    parser.add_argument("--judge-model", default=DEFAULT_JUDGE, choices=sorted(JUDGE_PRICE_FILES))
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    rows = read_sheet(args.sheet)
    price = judge_price(args.judge_model)
    if args.number == 1:
        drafts = sheet_drafts(rows)
    else:
        files = read_round(boto3.client("s3"), args.bucket, args.number)
        if not files:
            print(f"no drafts under s3://{args.bucket}/{EVAL_PREFIX.format(n=args.number)}",
                  file=sys.stderr)
            return 1
        drafts = round_drafts(files)
    bedrock = boto3.client("bedrock-runtime", region_name=price["region"],
                           config=Config(retries={"max_attempts": 8, "mode": "adaptive"}))
    results, summary = score(
        rows, drafts, lambda t, c, d, f: judge(bedrock, args.judge_model, t, c, d, f),
        args.judge_model)
    csv_path, md_path = write_results(results, summary, args.number, args.out_dir)
    print(summary_text(args.number, summary))
    print("Spot check (judge verdicts):")
    for r in spot_check(results):
        print(verdict_text(r))
    print(f"\nwrote {csv_path} and {md_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
