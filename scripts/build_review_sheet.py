"""Build the human review sheet from the Nova Pro drafts (Day 10, Task 3).

    .venv/bin/python scripts/build_review_sheet.py [--out review/metadata_review.csv]
                                                   [--bucket edp-beta-silver-<account>]

Reads every draft under s3://<silver>/_metadata/drafts/ (needs AWS credentials) and writes one CSV:
one row per table (column is empty; description and business_area) and one row per column
(description, pii, pii_kind). Per row:
  draft_*   what the model wrote; never edited
  flag      a best guess at what deserves a closer look: pii, vague, cryptic name (see `flags`)
  decision  empty. The reviewer types "approve" (final_* equals draft_*) or "fix" (final_* edited)
  final_*   prefilled with the draft; edit these when the decision is "fix"
Flagged rows come first. The merge of the PR that carries this file is the approval; the publish
job (glue/metadata_publish.py) refuses a row with an empty decision.
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
from pathlib import Path

ACCOUNT = "496744632397"
DRAFTS_PREFIX = "_metadata/drafts/"
DEFAULT_OUT = Path(__file__).resolve().parents[1] / "review" / "metadata_review.csv"

FIELDS = [
    "table", "column",
    "draft_description", "draft_business_area", "draft_pii", "draft_pii_kind",
    "flag", "decision",
    "final_description", "final_business_area", "final_pii", "final_pii_kind",
]

# ---------- the flags ----------
# Abbreviations that need a human to confirm the meaning, and numbered columns (`_1`, `_2`).
CRYPTIC_PARTS = {
    "cd", "flg", "chan", "cust", "ord", "src", "tmp", "val", "typ", "stat", "cat", "desc", "num",
    "nbr", "ind", "idx", "pmt", "amt", "dt", "tm", "usr", "mthd", "rsp", "rsn", "carr", "attr",
    "wt", "disc", "ost", "prod", "qty", "ref", "lvl", "cnt", "txn", "addr", "ctry", "curr",
}
VAGUE_PHRASES = (
    "some ", "various", "etc", "flag indicating some", "often empty", "always empty",
    "usually", "may be", "might", "unclear", "unknown purpose", "miscellaneous", "other data",
    "related condition", "general information", "additional information", "details about",
)
PII_NAME = re.compile(r"(^|_)(e?mail|phone|mobile|tel|address|street|zip|postal|first_?name|"
                      r"last_?name|full_?name|customer_?name|birth|dob|ssn|ip|customer_id)($|_)")
MIN_WORDS = 4  # a description shorter than this says little more than the column name


def name_parts(name: str) -> list[str]:
    return [p for p in re.split(r"_+", name.lower()) if p]


def is_cryptic(name: str) -> bool:
    """A name with an abbreviation from CRYPTIC_PARTS or a number part like `_2`. System columns
    (`_change_ts`, `_batch_id`) are not cryptic."""
    if name.startswith("_"):
        return False
    parts = name_parts(name)
    if not parts:
        return False
    return any(p.isdigit() or p in CRYPTIC_PARTS for p in parts)


def is_vague(description: str) -> bool:
    text = description.strip().lower()
    if len(text.split()) < MIN_WORDS:
        return True
    return any(phrase in text for phrase in VAGUE_PHRASES)


def flags(column: str, description: str, pii: str = "", pii_kind: str = "") -> str:
    """The flags of one row as text, `; `-separated; empty when nothing stands out. A table row
    passes column="" and is only checked for a vague description."""
    found = []
    if column:
        if pii == "yes":
            found.append("pii")
        elif PII_NAME.search(column.lower()):
            found.append("pii (draft says no, the name suggests personal data)")
        if is_cryptic(column):
            found.append("cryptic name")
    if is_vague(description):
        found.append("vague")
    return "; ".join(found)


# ---------- the rows ----------
def rows_for(draft: dict) -> list[dict]:
    """The table row, then one row per column in the draft's own order."""
    rows = [{
        "table": draft["table"], "column": "",
        "draft_description": draft["table_description"],
        "draft_business_area": draft["business_area"],
        "draft_pii": "", "draft_pii_kind": "",
        "flag": flags("", draft["table_description"]),
    }]
    for col in draft["columns"]:
        rows.append({
            "table": draft["table"], "column": col["name"],
            "draft_description": col["description"],
            "draft_business_area": "",
            "draft_pii": col["pii"], "draft_pii_kind": col.get("pii_kind") or "",
            "flag": flags(col["name"], col["description"], col["pii"], col.get("pii_kind") or ""),
        })
    for row in rows:
        row["decision"] = ""
        row["final_description"] = row["draft_description"]
        row["final_business_area"] = row["draft_business_area"]
        row["final_pii"] = row["draft_pii"]
        row["final_pii_kind"] = row["draft_pii_kind"]
    return rows


def build_rows(drafts: list[dict]) -> list[dict]:
    """All rows, flagged first. Inside each group the order is table by table, the table row
    before its columns, columns in their position in the table."""
    indexed = []
    for draft in sorted(drafts, key=lambda d: d["table"]):
        for position, row in enumerate(rows_for(draft)):
            indexed.append((0 if row["flag"] else 1, row["table"], position, row))
    indexed.sort(key=lambda item: item[:3])
    return [row for *_, row in indexed]


def write_csv(rows: list[dict], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def read_drafts(s3, bucket: str) -> list[dict]:
    drafts = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=DRAFTS_PREFIX):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".json"):
                body = s3.get_object(Bucket=bucket, Key=obj["Key"])["Body"].read()
                drafts.append(json.loads(body))
    return drafts


def main(argv=None) -> int:
    import boto3

    parser = argparse.ArgumentParser()
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    parser.add_argument("--bucket", default=f"edp-beta-silver-{ACCOUNT}")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    drafts = read_drafts(boto3.client("s3"), args.bucket)
    if not drafts:
        print(f"no drafts under s3://{args.bucket}/{DRAFTS_PREFIX}", file=sys.stderr)
        return 1
    rows = build_rows(drafts)
    write_csv(rows, args.out)
    flagged = sum(1 for r in rows if r["flag"])
    print(f"{len(drafts)} tables, {len(rows)} rows, {flagged} flagged -> {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
