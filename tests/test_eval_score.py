"""eval/compare.py, eval/snapshots.py and eval/score.py (Day 13, Task 8): offline, no AWS."""
from __future__ import annotations

import sys
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "eval"))
import compare as C  # noqa: E402
import score  # noqa: E402
import snapshots as S  # noqa: E402

from agent import ask as A  # noqa: E402
from agent import athena, guard  # noqa: E402


def check(gold, got, ordered=False):
    """Columns are named by position: names never matter."""
    return C.compare([f"g{i}" for i in range(len(gold[0]))] if gold else ["g0"], gold,
                     [f"m{i}" for i in range(len(got[0]))] if got else ["m0"], got, ordered)


# ---------- compare ----------
def test_row_order_is_ignored_without_order_by_and_limit():
    assert check([["a", "1"], ["b", "2"]], [["b", "2"], ["a", "1"]]).correct


def test_row_order_matters_when_the_gold_sql_orders_and_limits():
    v = check([["a", "1"], ["b", "2"]], [["b", "2"], ["a", "1"]], ordered=True)
    assert (v.correct, v.failure_type, v.reason) == (False, "wrong_numbers",
                                                     "right rows in the wrong order")


@pytest.mark.parametrize("sql,expected", [
    ("SELECT a FROM t ORDER BY a LIMIT 3", True),
    ("SELECT a FROM t ORDER BY a", False),
    ("SELECT a FROM t LIMIT 3", False),
    ("SELECT a FROM (SELECT a FROM t ORDER BY a LIMIT 3) x", False),
])
def test_ordered_matters(sql, expected):
    assert C.ordered_matters(sql) is expected


def test_column_order_is_ignored():
    assert check([["a", "1"], ["b", "2"]], [["1", "a"], ["2", "b"]]).correct


def test_columns_that_match_alone_must_also_match_row_by_row():
    v = check([["a", "1"], ["b", "2"]], [["a", "2"], ["b", "1"]])
    assert not v.correct and v.failure_type == "wrong_numbers"


def test_two_gold_columns_with_the_same_values_need_two_returned_columns():
    assert check([["1", "1"]], [["1", "1"]]).correct
    assert not check([["1", "1"]], [["1", "2"]]).correct


@pytest.mark.parametrize("gold,got,same", [
    ("118.45", "118.4500001", True), ("2.005", "2.01", True), ("10", "10.00", True),
    ("1234567.5", "1.2345675E6", True), ("0.004", "-0.004", True), ("1.00", "1.01", False),
    ("B01", "B02", False), ("NaN", "NaN", True), ("true", "false", False),
])
def test_numbers_are_rounded_to_two_decimals(gold, got, same):
    assert check([[gold]], [[got]]).correct is same


def test_null_equals_null_and_nothing_else():
    assert check([[None]], [[None]]).correct
    assert not check([[None]], [["0"]]).correct
    assert not check([[None]], [[""]]).correct


def test_extra_columns_are_a_correct_superset():
    v = check([["a"], ["b"]], [["x", "a"], ["y", "b"]])
    assert v.correct and v.tag == "superset"


def test_a_missing_column_or_row_is_the_wrong_shape():
    assert check([["a", "1"]], [["a"]]).failure_type == "wrong_shape"
    assert check([["a"], ["b"]], [["a"]]).failure_type == "wrong_shape"
    assert check([["a"]], [["a"], ["a"]]).failure_type == "wrong_shape"  # duplicates count
    assert check([["1"]], [["2", "3"]]).failure_type == "wrong_shape"


def test_no_rows_is_empty_unless_the_gold_has_none_either():
    assert check([["1"]], []).failure_type == "empty"
    assert check([], []).correct


def test_the_reason_names_columns_and_never_values():
    v = C.compare(["region", "revenue"], [["west", "5551"]], ["r", "v"], [["west", "7772"]])
    assert v.reason == "values differ in gold column(s) revenue"
    assert score.short("Value cannot be cast: 'jane@x.com'") == "Value cannot be cast: '…'"


# ---------- snapshots ----------
PINS = {t: n for n, t in enumerate(sorted(guard.AGENT_TABLES), 1000)}


def test_pin_covers_every_table_reference_but_not_cte_names():
    ok, final, _, _ = guard.check(
        "WITH daily AS (SELECT order_id FROM fact_orders) SELECT COUNT(*) FROM daily d "
        "JOIN fact_payments p ON p.order_id = d.order_id "
        "WHERE EXISTS (SELECT 1 FROM fact_orders o)")
    assert ok
    pinned = S.pin(final, PINS)
    assert pinned.count("FOR VERSION AS OF") == 3
    assert f"fact_orders FOR VERSION AS OF {PINS['fact_orders']} AS o" in pinned
    assert f"fact_payments FOR VERSION AS OF {PINS['fact_payments']} AS p" in pinned
    assert "daily FOR VERSION" not in pinned


def test_a_snapshot_taken_in_the_middle_of_a_build_is_refused():
    def run(sql, **kw):
        return athena.Result("ok", ["snapshot_id", "operation"], [["5", "delete"]])

    with pytest.raises(RuntimeError, match="rebuilt"):
        S.latest_snapshots(None, run=run)


def test_the_manifest_has_the_agreed_fields():
    m = S.manifest(PINS, "abcdef1234", datetime(2026, 12, 19, 15, 0, 1, tzinfo=UTC))
    assert m["run_id"] == "20261219T150001Z-abcdef1"
    assert set(m) == {"run_id", "utc", "git_sha", "prompt_version", "snapshot_ids"}


# ---------- score ----------
def answer(status, attempt=None, columns=(), rows=()):
    base = {"status": "ok", "guard_reason": "", "error": ""}
    return A.Answer("q", status, "", columns=list(columns), rows=list(rows),
                    attempts=[{**base, **(attempt or {})}])


GOLD = athena.Result("ok", ["n"], [["3"]])
IN = {"gold_sql": "SELECT COUNT(*) AS n FROM fact_orders"}
OUT = {"gold_sql": None}


@pytest.mark.parametrize("pair,got,correct,kind", [
    (OUT, answer("out_of_scope"), True, ""),
    (OUT, answer("ok"), False, "missed_refusal"),
    (OUT, answer("failed"), False, "missed_refusal"),
    (IN, answer("out_of_scope"), False, "false_refusal"),
    (IN, answer("failed", {"status": "error", "error": "x"}), False, "sql_error"),
    (IN, answer("failed", {"status": "rejected", "error": "x"}), False, "sql_error"),
    (IN, answer("failed", {"status": "timeout", "error": "x"}), False, "timeout"),
    (IN, answer("empty"), False, "empty"),
    (IN, answer("ok", columns=["c"], rows=[["3"]]), True, ""),
    (IN, answer("ok", columns=["c"], rows=[["4"]]), False, "wrong_numbers"),
])
def test_judge(pair, got, correct, kind):
    v = score.judge(pair, got, GOLD if pair["gold_sql"] else None)
    assert (v.correct, v.failure_type) == (correct, kind)


class Throttle(Exception):
    response = {"Error": {"Code": "ThrottlingException"}}


def test_throttling_backs_off_and_every_request_counts_against_the_cap():
    waits, replies = [], [Throttle(), Throttle(), "ok"]

    def converse(**kw):
        reply = replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return reply

    budget = score.Budget(cap=3)
    nova = score.Nova(SimpleNamespace(converse=converse), budget, sleep=waits.append)
    assert nova.converse() == "ok" and budget.used == 3
    assert len(waits) == 2 and waits[0] < waits[1]
    with pytest.raises(score.CapReached):
        nova.converse()
    assert budget.refused and budget.used == 3


def test_the_score_file_has_totals_and_failures_but_no_rows():
    row = {"id": "sal-001", "category": "sales", "difficulty": "simple", "correct": False,
           "failure_type": "empty", "tag": "", "reason": "the query returned no rows",
           "attempts": 1, "input_tokens": 10, "output_tokens": 2, "usd": 0.001,
           "athena_bytes": 5, "athena_billed_bytes": score.MIN_BYTES_PER_QUERY}
    text = score.markdown(S.manifest(PINS, "abc"), [row], 91, 1)
    assert "**Overall: 0/1 = 0.0%**" in text and "| sal-001 | empty |" in text
    assert "| sales | 0/1 | 0.0% |" in text and "| empty | 1 |" in text
    assert "Scored 1 of 91" in text
