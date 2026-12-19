"""eval/compare.py, eval/snapshots.py and eval/score.py (Day 13, Task 8): offline, no AWS."""
from __future__ import annotations

import io
import json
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
    ("118.45", "118.4500001", True), ("10", "10.00", True), ("1234567.5", "1.2345675E6", True),
    ("116.92", "116.9239", True), ("0.0769", "0.07692", True), ("3.707", "3.71", True),
    ("1.00", "1.01", False), ("1.8467", "1.8515", False), ("0", "0.0001", False),
    ("2889", "2886", False), ("100000", "100001", False),
    ("B01", "B02", False), ("NaN", "NaN", True), ("true", "false", False),
])
def test_non_integer_numbers_are_equal_within_a_tenth_of_a_percent(gold, got, same):
    assert check([[gold]], [[got]]).correct is same


def test_close_numbers_must_still_pair_with_the_right_row():
    assert check([["a", "1.5000"], ["b", "1.5001"]], [["a", "1.5000"], ["b", "1.5001"]]).correct
    assert not check([["a", "1.5"], ["b", "2.5"]], [["a", "2.5001"], ["b", "1.5001"]]).correct


def test_a_midnight_timestamp_equals_its_date():
    assert check([["2026-09-01"]], [["2026-09-01 00:00:00.000000 UTC"]]).correct
    assert not check([["2026-09-01"]], [["2026-09-01 04:00:00.000000 UTC"]]).correct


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
    assert "PROVISIONAL" not in text
    assert "**Overall: 0/1 = 0.0%**" in text and "| sal-001 | empty |" in text
    assert "| sales | 0/1 | 0.0% |" in text and "| empty | 1 |" in text
    assert "Scored 1 of 91" in text


# ---------- rescore ----------
class FakeRunS3:
    """A saved run in memory: list_objects_v2 and get_object only (nothing may be written)."""

    def __init__(self, records, manifest):
        folder = f"eval_runs/{manifest['run_id']}/"
        self.objects = {folder + f"{r['id']}.json": r for r in records}
        self.objects[folder + "manifest.json"] = manifest

    def list_objects_v2(self, Bucket, Prefix):
        return {"Contents": [{"Key": k} for k in self.objects if k.startswith(Prefix)]}

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(json.dumps(self.objects[Key]).encode())}


def saved(pid, gold_sql, *, rows=(("3",),), status="ok", refused=False, question=None):
    attempt = {"status": "rejected" if refused else status, "out_of_scope": refused, "error": "",
               "guard_reason": "out of scope: x" if refused else "", "input_tokens": 100,
               "output_tokens": 10, "bytes_scanned": 7, "guard_ok": not refused}
    return {"id": pid, "question": question or f"question {pid}?", "gold_sql": gold_sql,
            "attempts": [attempt],
            "nova_result": {"columns": ["n"] if rows else [], "rows": [list(r) for r in rows]}}


def key(pid, gold_sql):
    return {"id": pid, "question": f"question {pid}?", "gold_sql": gold_sql,
            "category": "orders", "difficulty": "simple"}


COUNT = "SELECT COUNT(*) AS n FROM fact_orders"
TEST_COUNT = COUNT + " WHERE is_test"


def test_rescore_runs_only_the_pinned_gold_sql_against_the_saved_results(tmp_path, monkeypatch):
    queries = []

    def run(sql, **kw):
        queries.append(sql)
        return athena.Result("ok", ["n"], [["4" if "is_test" in sql else "3"]], 50)

    def clients(name):
        assert name == "athena", "a rescore never calls Bedrock"
        return object()

    monkeypatch.setattr(score.athena, "run", run)
    manifest = S.manifest(PINS, "abcdef1", datetime(2026, 12, 19, tzinfo=UTC))
    s3 = FakeRunS3([saved("a", COUNT), saved("b", COUNT), saved("oos", None, rows=(),
                    refused=True), saved("old", COUNT, question="another?"),
                    saved("gone", COUNT)], manifest)
    pairs = [key("a", COUNT), key("b", TEST_COUNT), key("oos", None), key("old", COUNT),
             key("new", COUNT)]
    path, rows = score.rescore(manifest["run_id"], s3, clients, pairs, tmp_path,
                               datetime(2026, 12, 20, 8, 30, tzinfo=UTC))
    assert [(r["id"], r["correct"]) for r in rows] == [("a", True), ("b", False), ("oos", True)]
    assert len(queries) == 2  # one per gold SQL, none for the refusal or the skipped pairs
    assert all(f"FOR VERSION AS OF {PINS['fact_orders']}" in q for q in queries)
    assert path.name == f"{manifest['run_id']}-rescore-20261220T083000Z.md"
    text = path.read_text()
    assert "**Overall: 2/3 = 66.7%**" in text
    assert "Gold SQL changed since the run: b" in text
    assert "Not scored: old (the question has changed), new (not in the run)" in text
    assert "no longer in the answer key: gone" in text
    assert "0 calls in this rescore" in text and "300 input + 30 output" in text


@pytest.mark.parametrize("record,status", [
    (saved("a", COUNT), "ok"), (saved("a", COUNT, status="empty", rows=()), "empty"),
    (saved("a", COUNT, status="timeout", rows=()), "failed"),
    (saved("a", COUNT, status="error", rows=()), "failed"),
    (saved("a", COUNT, refused=True, rows=()), "out_of_scope"),
])
def test_the_saved_answer_keeps_the_status_of_the_run(record, status):
    assert score.saved_answer(record).status == status


def test_rescoring_an_unknown_run_is_an_error():
    s3 = FakeRunS3([], {"run_id": "there"})
    with pytest.raises(RuntimeError, match="no run"):
        score.load_run(s3, "not-there")
