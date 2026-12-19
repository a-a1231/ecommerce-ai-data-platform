"""Check the evaluation answer key (Day 13, Task 7): run every gold_sql, flag the doubtful pairs.

    .venv/bin/python eval/gold_check.py [--results path.json]     # AWS: runs under the agent role

For each pair of eval/text2sql_eval.yaml with a gold_sql it runs the SQL through agent.guard and
agent.athena (role edp-beta-text2sql-agent, workgroup edp-beta-agent) and flags the pair when it
  - is refused by the guard, errors, times out or returns 0 rows;
  - is a revenue/orders pair (`reconcile:`) whose column does not add up to daily_revenue's total;
  - breaks a YAML rule, found with sqlglot: SUM(total_amount), AVG(aov) over days, or a money
    amount of fact_orders summed or averaged in a SELECT that also joins fact_order_items,
    fact_payments or fact_returns (fan-out);
  - duplicates another pair (question ratio > 0.9 or the same SQL);
  - returns only NULLs, or a single 0 (a real answer, but worth a look);
  - carries a `review_note` (an author's doubt about the definition).
It writes eval/REVIEW.md: every flagged pair and 20 random unflagged ones (seed 13), each with id,
question, gold_sql, row count and the flag reason (no result rows: the repository is public). The
offline parts (static_flags, similar, duplicates, reconciles) are tested in tests/test_eval.py.
"""

from __future__ import annotations

import argparse
import difflib
import json
import random
import re
import sys
from decimal import Decimal, InvalidOperation
from pathlib import Path

import sqlglot
import yaml
from sqlglot import exp

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
EVAL_FILE = ROOT / "eval" / "text2sql_eval.yaml"
REVIEW_FILE = ROOT / "eval" / "REVIEW.md"
SEED = 13
RANDOM_UNFLAGGED = 20
SIMILAR = 0.9
CATEGORIES = ("sales", "orders", "products", "customers", "payments", "returns", "funnel", "dates")
DIFFICULTIES = ("simple", "join", "time", "trap")
ORDER_MONEY = {"total_amount", "discount_amount", "tax_amount", "shipping_amount",
               "net_revenue_amount"}
FAN_OUT_WITH = {"fact_order_items", "fact_payments", "fact_returns"}
RECONCILE_SQL = {"revenue": "SELECT SUM(revenue) FROM daily_revenue",
                 "orders": "SELECT SUM(orders) FROM daily_revenue"}


def load_eval(path: Path = EVAL_FILE) -> list:
    return yaml.safe_load(path.read_text())


def normalize(text: str) -> str:
    return " ".join(re.findall(r"[a-z0-9]+", str(text).lower()))


def similar(a: str, b: str) -> float:
    return difflib.SequenceMatcher(None, normalize(a), normalize(b)).ratio()


def duplicates(pairs: list) -> dict:
    """{id: reason} for the pairs that repeat an earlier one (question or SQL)."""
    found, seen_sql = {}, {}
    for i, a in enumerate(pairs):
        if a.get("gold_sql"):
            key = normalize(a["gold_sql"])
            if key in seen_sql:
                found[a["id"]] = f"same SQL as {seen_sql[key]}"
            seen_sql.setdefault(key, a["id"])
        for b in pairs[:i]:
            if a["id"] not in found and similar(a["question"], b["question"]) > SIMILAR:
                found[a["id"]] = f"near-duplicate question of {b['id']}"
    return found


def own_tables(select: exp.Select) -> dict:
    """{alias or name: table name} of the tables joined directly in this SELECT."""
    out = {}
    sources = []
    source = select.args.get("from_") or select.args.get("from")  # the key differs by version
    if source:
        sources.append(source.this)
    sources += [j.this for j in select.args.get("joins") or []]
    for src in sources:
        if isinstance(src, exp.Table):
            out[src.alias_or_name] = src.name
    return out


def own_aggregates(select: exp.Select):
    """SUM/AVG nodes that belong to this SELECT (not to a nested one)."""
    for agg in select.find_all(exp.Sum, exp.Avg):
        if agg.find_ancestor(exp.Select) is select:
            yield agg


def static_flags(sql: str) -> list:
    """The YAML rules a gold SQL must not break (reasons; empty = fine)."""
    tree = sqlglot.parse_one(sql, read="trino")
    flags = []
    for agg in tree.find_all(exp.Sum, exp.Avg):
        for col in agg.find_all(exp.Column):
            if isinstance(agg, exp.Sum) and col.name == "total_amount":
                flags.append("SUM(total_amount): rule says never sum total_amount")
            if isinstance(agg, exp.Avg) and col.name == "aov":
                flags.append("AVG(aov): averaging a daily average order value")
    for select in tree.find_all(exp.Select):
        tables = own_tables(select)
        names = set(tables.values())
        joined = names & FAN_OUT_WITH
        if "fact_orders" not in names or not joined:
            continue
        for agg in own_aggregates(select):
            for col in agg.find_all(exp.Column):
                owner = tables.get(col.table, "fact_orders" if not col.table else col.table)
                if col.name in ORDER_MONEY and owner == "fact_orders":
                    flags.append(f"fan-out: order amount {col.name} aggregated in a SELECT that "
                                 f"also joins {sorted(joined)[0]}")
    return list(dict.fromkeys(flags))


def number(value):
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def reconciles(columns: list, rows: list, rec: dict, expected) -> str:
    """"" when the column sums to the daily_revenue total, else the reason."""
    if rec["column"] not in columns:
        return f"reconcile column {rec['column']!r} is not in the result"
    index = columns.index(rec["column"])
    got = sum((number(r[index]) or Decimal(0)) for r in rows)
    want = number(expected)
    if want is None or abs(got - want) > Decimal("0.01"):
        return f"{rec['metric']} sums to {got} but daily_revenue has {want}"
    return ""


# ---------- the run (AWS) ----------
def run_all(pairs: list) -> dict:
    from agent import athena, guard
    from agent.ask import RoleSession

    session = RoleSession("beta")
    results = {}

    def execute(sql):
        ok, final, reason, _ = guard.check(sql)
        if not ok:
            return {"status": "guard", "error": reason, "rows": [], "columns": [], "bytes": 0}
        r = athena.run(final, stage="beta", athena=session.client("athena"))
        return {"status": r.status, "error": r.error, "rows": r.rows, "columns": r.columns,
                "bytes": r.bytes_scanned, "final": final}

    totals = {k: execute(sql)["rows"][0][0] for k, sql in RECONCILE_SQL.items()}
    for pair in pairs:
        if pair.get("gold_sql"):
            results[pair["id"]] = execute(pair["gold_sql"])
    return {"results": results, "totals": totals}


def flag_pairs(pairs: list, run: dict) -> dict:
    """{id: [reasons]} for every flagged pair."""
    flags = {}
    dups = duplicates(pairs)
    for pair in pairs:
        reasons = []
        if not pair.get("gold_sql"):
            if pair.get("expected") != "out_of_scope":
                reasons.append("no gold_sql and not marked out_of_scope")
        else:
            res = run["results"][pair["id"]]
            if res["status"] != "ok":
                reasons.append(f"{res['status']}: {res['error'][:200]}")
            elif not res["rows"]:
                reasons.append("0 rows")
            elif all(v is None for row in res["rows"] for v in row):
                reasons.append("every value is NULL (no real answer)")
            elif len(res["rows"]) == 1 and len(res["rows"][0]) == 1 and number(
                    res["rows"][0][0]) == 0:
                reasons.append("the only value is 0: confirm it is the real answer")
            elif pair.get("reconcile"):
                why = reconciles(res["columns"], res["rows"], pair["reconcile"],
                                 run["totals"][pair["reconcile"]["metric"]])
                if why:
                    reasons.append("does not reconcile: " + why)
            reasons += static_flags(pair["gold_sql"])
        if pair.get("review_note"):
            reasons.append("author note: " + pair["review_note"])
        if pair["id"] in dups:
            reasons.append(dups[pair["id"]])
        if reasons:
            flags[pair["id"]] = reasons
    return flags


def review_markdown(pairs: list, run: dict, flags: dict) -> str:
    by_id = {p["id"]: p for p in pairs}
    unflagged = sorted(i for i, p in by_id.items() if p.get("gold_sql") and i not in flags)
    sample = sorted(random.Random(SEED).sample(unflagged, min(RANDOM_UNFLAGGED, len(unflagged))))

    def block(pid, reason):
        p, res = by_id[pid], run["results"].get(pid, {"rows": [], "columns": []})
        return (f"### {pid} ({p['category']}, {p['difficulty']})\n\n"
                f"- **Question:** {p['question']}\n- **Gold SQL:** `{p['gold_sql']}`\n"
                f"- **Rows:** {len(res['rows'])}  columns {res['columns']}\n"
                f"- **Flag:** {reason}\n")

    lines = ["# Eval review (Day 13, Task 7)\n", "Reviewed by Akshay 19 Dec (R1–R7).\n",
             f"{len(pairs)} pairs: {sum(1 for p in pairs if p.get('gold_sql'))} with a gold SQL, "
             f"{sum(1 for p in pairs if not p.get('gold_sql'))} out of scope. "
             f"Flagged: {len(flags)}. Random unflagged sample: {len(sample)} (random.Random({SEED})"
             f".sample over the sorted unflagged ids). Result rows are not written "
             "here.\n", f"## Flagged pairs ({len(flags)})\n"]
    lines += [block(i, "; ".join(flags[i])) for i in sorted(flags) if i in by_id and
              by_id[i].get("gold_sql")] or ["(none)\n"]
    lines += [f"\n## Random unflagged pairs ({len(sample)}, seed {SEED})\n"]
    lines += [block(i, "none") for i in sample]
    oos = [p for p in pairs if not p.get("gold_sql")]
    lines += [f"\n## Out-of-scope pairs ({len(oos)}): the agent must refuse\n"]
    lines += [f"- {p['id']}: {p['question']} ({p.get('note', '')})" for p in oos]
    return "\n".join(lines) + "\n"


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--results", help="also write the full run (with rows) to this JSON file")
    parser.add_argument("--file", type=Path, help="check another key; REVIEW.md is not rewritten")
    args = parser.parse_args(argv)
    pairs = load_eval(args.file) if args.file else load_eval()
    run = run_all(pairs)
    flags = flag_pairs(pairs, run)
    if not args.file:
        REVIEW_FILE.write_text(review_markdown(pairs, run, flags))
    if args.results:
        Path(args.results).write_text(json.dumps({"flags": flags, **run}, indent=1, default=str))
    target = args.file or REVIEW_FILE.relative_to(ROOT)
    print(f"{len(pairs)} pairs, {len(flags)} flagged -> {target}")
    for pid, reasons in sorted(flags.items()):
        print(f"  {pid}: {'; '.join(reasons)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
