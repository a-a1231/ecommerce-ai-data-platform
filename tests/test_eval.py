"""eval/text2sql_eval.yaml and eval/gold_check.py (Day 13, Task 7): offline, no AWS."""
from __future__ import annotations

import sys
from collections import Counter
from pathlib import Path

import pytest
import sqlglot
import yaml
from sqlglot.errors import OptimizeError
from sqlglot.optimizer.qualify import qualify

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "eval"))
import gold_check as gc  # noqa: E402

from agent import guard  # noqa: E402

PAIRS = gc.load_eval()
SEMANTIC = {p.stem: yaml.safe_load(p.read_text())
            for p in sorted((ROOT / "semantic").glob("*.yaml"))}
SAMPLES = [s["question"] for d in SEMANTIC.values() for s in d["samples"]]
PILOT = [q for q in (ROOT / "eval" / "pilot_questions.txt").read_text().splitlines() if q]
HOLDOUT = gc.load_eval(ROOT / "eval" / "holdout.yaml")
SQL_PAIRS = [p for p in PAIRS if p.get("gold_sql")]
OOS = [p for p in PAIRS if not p.get("gold_sql")]


def test_size_categories_and_difficulties():
    assert 80 <= len(PAIRS) <= 100 and len(SAMPLES) == 19 and len(PILOT) == 6
    assert {p["category"] for p in PAIRS} == set(gc.CATEGORIES)
    assert {p["difficulty"] for p in PAIRS} == set(gc.DIFFICULTIES)
    counts = Counter(p["category"] for p in SQL_PAIRS)
    assert min(counts.values()) >= 7, counts
    assert Counter(p["difficulty"] for p in SQL_PAIRS)["trap"] >= 15


def test_ids_are_unique_and_every_pair_has_the_fields():
    assert len({p["id"] for p in PAIRS}) == len(PAIRS)
    for p in PAIRS:
        assert {"id", "category", "difficulty", "question", "gold_sql"} <= set(p)
        assert p["question"].strip().endswith(("?", ".")), p["id"]


def test_five_or_six_out_of_scope_pairs_have_no_sql_and_say_so():
    assert 5 <= len(OOS) <= 8
    for p in OOS:
        assert p["gold_sql"] is None and p["expected"] == "out_of_scope"
    assert all(p.get("expected") != "out_of_scope" for p in SQL_PAIRS)


@pytest.mark.parametrize("pair", PAIRS, ids=[p["id"] for p in PAIRS])
def test_no_eval_question_repeats_a_sample_or_a_pilot_question(pair):
    # pairs made from the pilot on purpose (source: pilot) are only checked against the samples
    question = pair["question"]
    for other in SAMPLES + ([] if pair.get("source") == "pilot" else PILOT):
        assert gc.similar(question, other) <= gc.SIMILAR, (question, other)


def test_no_duplicates_inside_the_eval_set():
    assert gc.duplicates(PAIRS) == {}


def test_the_holdout_is_new_and_covers_every_area():
    assert 10 <= len(HOLDOUT) <= 14
    assert {p["category"] for p in HOLDOUT} == set(gc.CATEGORIES)
    assert sum(p["difficulty"] == "trap" for p in HOLDOUT) >= 3
    assert not {p["id"] for p in HOLDOUT} & {p["id"] for p in PAIRS}
    assert gc.duplicates(PAIRS + HOLDOUT) == {}
    for pair in HOLDOUT:
        for other in SAMPLES + PILOT + [p["question"] for p in PAIRS]:
            assert gc.similar(pair["question"], other) <= gc.SIMILAR, (pair["id"], other)


def schema():
    return {t: {c["name"]: "varchar" for c in d["columns"] if c["masked"] != "dropped"}
            for t, d in SEMANTIC.items()}


@pytest.mark.parametrize("pair", SQL_PAIRS + HOLDOUT,
                         ids=[p["id"] for p in SQL_PAIRS + HOLDOUT])
def test_every_gold_sql_passes_the_guard_and_uses_real_columns_and_breaks_no_rule(pair):
    ok, final, reason, _ = guard.check(pair["gold_sql"])
    assert ok, reason
    try:
        qualify(sqlglot.parse_one(pair["gold_sql"], read="trino"), schema=schema(),
                dialect="trino", validate_qualify_columns=True)
    except OptimizeError as err:
        pytest.fail(str(err))
    assert gc.static_flags(pair["gold_sql"]) == []
    if pair.get("reconcile"):
        assert pair["reconcile"]["metric"] in gc.RECONCILE_SQL


# ---------- the checks themselves ----------
@pytest.mark.parametrize("sql,fragment", [
    ("SELECT SUM(total_amount) FROM fact_orders", "total_amount"),
    ("SELECT AVG(aov) FROM daily_revenue", "AVG(aov)"),
    ("SELECT SUM(o.net_revenue_amount) FROM fact_orders o JOIN fact_order_items i "
     "ON i.order_id = o.order_id", "fan-out"),
    ("SELECT AVG(o.discount_amount) FROM fact_orders o JOIN fact_payments p "
     "ON p.order_id = o.order_id", "fan-out"),
    ("SELECT SUM(net_revenue_amount) FROM fact_orders JOIN fact_returns USING (order_id)",
     "fan-out"),
])
def test_static_flags_catch_the_rule_breakers(sql, fragment):
    assert any(fragment in f for f in gc.static_flags(sql)), gc.static_flags(sql)


@pytest.mark.parametrize("sql", [
    "SELECT SUM(revenue) / SUM(orders) FROM daily_revenue",
    "SELECT COUNT(DISTINCT o.order_id) FROM fact_orders o JOIN fact_order_items i "
    "ON i.order_id = o.order_id",
    "SELECT SUM(i.line_amount) FROM fact_orders o JOIN fact_order_items i "
    "ON i.order_id = o.order_id",
    "SELECT SUM(t.x) FROM (SELECT SUM(o.net_revenue_amount) AS x FROM fact_orders o) t "
    "JOIN fact_order_items i ON 1 = 1",
])
def test_static_flags_leave_the_correct_patterns_alone(sql):
    assert gc.static_flags(sql) == []


def test_duplicates_by_question_and_by_sql():
    pairs = [
        {"id": "a", "question": "How many orders were cancelled?", "gold_sql": "SELECT 1 FROM t"},
        {"id": "b", "question": "How many orders were cancelled", "gold_sql": "SELECT 2 FROM t"},
        {"id": "c", "question": "Something else entirely about regions",
         "gold_sql": "select 1 from t"},
    ]
    assert gc.duplicates(pairs) == {"b": "near-duplicate question of a", "c": "same SQL as a"}


def test_reconcile_compares_the_column_sum_with_the_total():
    cols, rows = ["region", "revenue"], [["a", "100.50"], ["b", "20.25"]]
    rec = {"column": "revenue", "metric": "revenue"}
    assert gc.reconciles(cols, rows, rec, "120.75") == ""
    assert "sums to 120.75 but daily_revenue has 130" in gc.reconciles(cols, rows, rec, "130")
    assert "not in the result" in gc.reconciles(["x"], rows, rec, "1")


def run_with(rows, status="ok", columns=("n",)):
    pair = {"id": "x-1", "category": "sales", "difficulty": "simple", "question": "q?",
            "gold_sql": "SELECT n FROM daily_revenue"}
    run = {"results": {"x-1": {"status": status, "error": "boom", "rows": rows,
                               "columns": list(columns)}}, "totals": {}}
    return gc.flag_pairs([pair], run)


@pytest.mark.parametrize("rows,status,expect", [
    ([["5"]], "ok", None),
    ([], "ok", "0 rows"),
    ([[None]], "ok", "NULL"),
    ([["0"]], "ok", "only value is 0"),
    ([["1"]], "error", "error: boom"),
    ([["1"]], "guard", "guard: boom"),
    ([["1"]], "timeout", "timeout"),
])
def test_flag_pairs_for_errors_empty_null_and_zero(rows, status, expect):
    flags = run_with(rows, status)
    if expect is None:
        assert flags == {}
    else:
        assert expect in "; ".join(flags["x-1"])


def test_review_md_has_every_flagged_pair_and_twenty_unflagged_with_the_seed():
    pairs = [{"id": f"p-{i:03d}", "category": "sales", "difficulty": "simple", "question": f"q{i}?",
              "gold_sql": f"SELECT {i} FROM daily_revenue"} for i in range(40)]
    run = {"results": {p["id"]: {"status": "ok", "error": "", "rows": [["1"], ["2"], ["3"], ["4"]],
                                 "columns": ["n"]} for p in pairs}, "totals": {}}
    flags = {"p-003": ["why"], "p-009": ["because"]}
    text = gc.review_markdown(pairs, run, flags)
    assert "### p-003" in text and "### p-009" in text and "**Flag:** why" in text
    assert text.count("### ") == 22 and f"Random({gc.SEED})" in text
    assert text == gc.review_markdown(pairs, run, flags)  # fixed seed: same file every time
    assert "['1']" not in text and "First 3 rows" not in text  # no result rows in the repo
