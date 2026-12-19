"""Probe the agent's safe area under the agent role (Day 13, Task 6). Read-only.

    .venv/bin/python scripts/probe_agent_views.py --stage beta

Assumes edp-<stage>-text2sql-agent (STS), then in the agent workgroup edp-<stage>-agent with
database edp_<stage>_agent_views:
  1. SELECT COUNT(*) FROM daily_revenue works;
  2. SELECT * FROM edp_<stage>_gold.dim_customer LIMIT 1 is DENIED (a Gold table, even the masked
     one's source, is out of reach);
  3. every sample SQL of semantic/*.yaml runs and returns rows.
Anything denied that should work is reported with Athena's own words, so the missing permission
is visible; nothing here widens a permission. Exit 1 on any surprise.
"""

from __future__ import annotations

import argparse
import re
import sys
import time
from datetime import UTC, datetime

import build_agent_views as bav

DENIED = re.compile(r"not authorized|AccessDenied|Insufficient permissions|is not allowed|denied",
                    re.I)
DONE = ("SUCCEEDED", "FAILED", "CANCELLED")
TIMEOUT = 120  # the agent stops anything slower (Athena has no per-workgroup timeout)


def stamp() -> str:
    return f"[{datetime.now(UTC):%H:%M:%S}]"


def is_denied(reason: str) -> bool:
    return bool(DENIED.search(reason or ""))


def run(athena, stage: str, sql: str, sleep=time.sleep) -> tuple:
    """(state, reason, rows) of one query in the agent workgroup."""
    qid = athena.start_query_execution(
        QueryString=sql, WorkGroup=f"edp-{stage}-agent",
        QueryExecutionContext={"Database": bav.agent_database(stage)})["QueryExecutionId"]
    deadline = time.monotonic() + TIMEOUT
    while True:
        status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if status["State"] in DONE:
            break
        if time.monotonic() > deadline:
            athena.stop_query_execution(QueryExecutionId=qid)
            return "TIMEOUT", f"stopped after {TIMEOUT}s", []
        sleep(1)
    if status["State"] != "SUCCEEDED":
        return status["State"], status.get("StateChangeReason", ""), []
    rows = athena.get_query_results(QueryExecutionId=qid, MaxResults=100)["ResultSet"]["Rows"]
    return "SUCCEEDED", "", rows[1:]


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--stage", default="beta")
    args = parser.parse_args(argv)
    if args.stage not in bav.STAGE_ALLOWED:
        print("refused: beta only", file=sys.stderr)
        return 2
    import boto3

    arn = f"arn:aws:iam::{bav.ACCOUNT}:role/edp-{args.stage}-text2sql-agent"
    print(f"{stamp()} assume {arn}")
    creds = boto3.client("sts").assume_role(RoleArn=arn, RoleSessionName="edp-probe",
                                            DurationSeconds=3600)["Credentials"]
    athena = boto3.client("athena", aws_access_key_id=creds["AccessKeyId"],
                          aws_secret_access_key=creds["SecretAccessKey"],
                          aws_session_token=creds["SessionToken"])
    bad = []

    state, reason, rows = run(athena, args.stage, "SELECT COUNT(*) FROM daily_revenue")
    count = rows[0]["Data"][0].get("VarCharValue") if rows else None
    print(f"{stamp()} daily_revenue COUNT(*): {state} {count if rows else reason}")
    if state != "SUCCEEDED":
        bad.append(f"daily_revenue count: {state} {reason}")

    denied_sql = f"SELECT * FROM {bav.gold_database(args.stage)}.dim_customer LIMIT 1"
    state, reason, rows = run(athena, args.stage, denied_sql)
    ok = state == "FAILED" and is_denied(reason)
    print(f"{stamp()} gold dim_customer: {state} -> {'DENIED (good)' if ok else 'NOT DENIED'}"
          f" {reason[:200] if not ok else ''}")
    if not ok:
        bad.append(f"gold dim_customer was not denied: {state} {reason}")

    for table, doc in bav.load_semantic().items():
        for i, sample in enumerate(doc["samples"], 1):
            state, reason, rows = run(athena, args.stage, sample["sql"])
            good = state == "SUCCEEDED" and len(rows) > 0
            print(f"{stamp()} sample {table}#{i}: {state} rows={len(rows)}"
                  f"{'' if good else ' ' + reason[:300]}")
            if not good:
                bad.append(f"sample {table}#{i}: {state} rows={len(rows)} {reason}")
    for line in bad:
        print(f"{stamp()} PROBLEM {line}", file=sys.stderr)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
