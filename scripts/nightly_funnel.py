"""Old nightly funnel report (batch): sql/reports/nightly_funnel.sql for one New York day.

    python scripts/nightly_funnel.py --date 2026-10-01 [--stage beta] [--doc PATH]

Runs the SQL in Athena (workgroup primary, AWS credentials in the environment; reads
Bronze funnel_events only), prints the rows and writes or replaces that day's section of
docs/numbers/p5-batch-funnel.md.
The stage is a parameter (database edp_<stage>_bronze), never hard-coded. Beta only for now.
"""

from __future__ import annotations

import argparse
import re
import sys
import time
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SQL_FILE = ROOT / "sql" / "reports" / "nightly_funnel.sql"
DOC = ROOT / "docs" / "numbers" / "p5-batch-funnel.md"
STAGES = ("beta", "gamma", "prod")
COLUMNS = (
    "funnel_date", "device", "view_sessions", "add_cart_sessions", "checkout_sessions",
    "order_sessions", "view_to_add_cart", "add_cart_to_checkout", "checkout_to_order",
)
HEADER = (
    "# P5 batch funnel (old nightly report)\n\n"
    "Athena SQL straight on `edp_<stage>_bronze.funnel_events` (`sql/reports/nightly_funnel.sql`, "
    "run by `scripts/nightly_funnel.py --date YYYY-MM-DD`). Duplicates removed by event_id "
    "(lowest Kafka partition, offset); the day is the America/New_York date of event_time. "
    "Conversions are NULL when the denominator is 0. One section per day; a rerun replaces "
    "its section.\n"
)


def render_sql(stage: str, day: str, template: str | None = None) -> str:
    """Fill {database} and {day}; both are checked because they go into SQL text."""
    if stage not in STAGES:
        raise ValueError(f"stage must be one of {STAGES}, not {stage!r}")
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
        raise ValueError(f"date must be YYYY-MM-DD, not {day!r}")
    date.fromisoformat(day)  # a real calendar day
    text = template if template is not None else SQL_FILE.read_text()
    return text.replace("{database}", f"edp_{stage}_bronze").replace("{day}", day)


def fmt(value: str | None) -> str:
    """NULL stays visible; a ratio is shown with 4 decimals, counts and text as they are."""
    if value is None:
        return "NULL"
    return f"{float(value):.4f}" if re.fullmatch(r"\d+\.\d+(E-?\d+)?", value) else value


def markdown_section(day: str, stage: str, rows: list[list[str | None]]) -> str:
    lines = [f"## New York day {day} ({stage})", "", "| " + " | ".join(COLUMNS) + " |",
             "|" + "---|" * len(COLUMNS)]
    for row in rows:
        lines.append("| " + " | ".join(fmt(c) for c in row) + " |")
    if not rows:
        lines.append("| " + " | ".join(["(no events)"] + [""] * (len(COLUMNS) - 1)) + " |")
    return "\n".join(lines) + "\n"


def update_doc(text: str, day: str, section: str) -> str:
    """Replace the section of `day` (same stage heading) or add it; sections stay sorted by day."""
    head, *parts = re.split(r"(?m)^(?=## New York day )", text) if text else [HEADER]
    sections = {re.match(r"## New York day (\S+ \(\w+\))", p).group(1): p for p in parts}
    key = re.match(r"## New York day (\S+ \(\w+\))", section).group(1)
    sections[key] = section
    body = "\n".join(sections[k].rstrip("\n") + "\n" for k in sorted(sections))
    return head.rstrip("\n") + "\n\n" + body


def run_query(athena, sql: str, *, timeout: float = 300, poll: float = 2, sleep=time.sleep,
              clock=time.monotonic) -> tuple[list[list[str | None]], dict]:
    """(rows without header, statistics). Raises RuntimeError on a failed or slow query."""
    qid = athena.start_query_execution(QueryString=sql, WorkGroup="primary")["QueryExecutionId"]
    deadline = clock() + timeout
    while True:
        execution = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
        state = execution["Status"]["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        if clock() >= deadline:
            raise RuntimeError(f"Athena query {qid} still {state} after {timeout:.0f}s")
        sleep(poll)
    if state != "SUCCEEDED":
        raise RuntimeError(f"Athena query {state}: {execution['Status'].get('StateChangeReason')}")
    rows = athena.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
    return ([[c.get("VarCharValue") for c in r["Data"]] for r in rows[1:]],
            execution.get("Statistics", {}))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--date", required=True, help="New York day, YYYY-MM-DD")
    parser.add_argument("--stage", default="beta", choices=STAGES)
    parser.add_argument("--doc", type=Path, default=DOC)
    args = parser.parse_args(argv)
    sql = render_sql(args.stage, args.date)
    import boto3

    rows, stats = run_query(boto3.client("athena", region_name="us-east-1"), sql)
    section = markdown_section(args.date, args.stage, rows)
    print(section)
    scanned = stats.get("DataScannedInBytes")
    print(f"Athena scanned {scanned} bytes")
    old = args.doc.read_text() if args.doc.exists() else ""
    args.doc.parent.mkdir(parents=True, exist_ok=True)
    args.doc.write_text(update_doc(old or HEADER, args.date, section))
    return 0


if __name__ == "__main__":
    sys.exit(main())
