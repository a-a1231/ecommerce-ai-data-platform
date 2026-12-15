"""scripts/score_search.py with made-up profiles and vectors: no AWS. The eval file is checked
against its own rules, and the rankers and the metrics against small hand-worked cases."""
from __future__ import annotations

import csv
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import score_search as ss  # noqa: E402

PROFILES = [
    {"id": "g.refunds", "text": "money given back to customers refund amount", "vector": [1, 0, 0]},
    {"id": "g.calendar", "text": "one row per calendar day weekend holiday", "vector": [0, 1, 0]},
    {"id": "g.orders", "text": "one row per order placed on the shop", "vector": [0, 0, 1]},
]


def write_csv(path, rows):
    with path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["id", "question", "right_tables", "kind"])
        w.writerows(rows)
    return path


def test_the_real_eval_file_is_well_formed():
    rows = list(csv.DictReader((ROOT / "eval" / "search_questions.csv").open(newline="")))
    assert len(rows) >= 40
    assert len({r["id"] for r in rows}) == len(rows)
    assert {r["kind"] for r in rows} == {"easy", "hard"}
    tables = {t for r in rows for t in r["right_tables"].split(";")}
    assert len(tables) == 21
    assert all(1 <= len(r["right_tables"].split(";")) <= 2 for r in rows)


def test_read_questions_checks_tables_kinds_and_coverage(tmp_path):
    ids = {"g.refunds", "g.calendar"}
    ok = write_csv(tmp_path / "a.csv", [["q1", "x", "g.refunds", "easy"],
                                        ["q2", "y", "g.calendar;g.refunds", "hard"]])
    assert ss.read_questions(ok, ids)[1]["right"] == ["g.calendar", "g.refunds"]
    with pytest.raises(ss.EvalError, match="no profile for g.nope"):
        ss.read_questions(write_csv(tmp_path / "b.csv", [["q1", "x", "g.nope", "easy"]]), ids)
    with pytest.raises(ss.EvalError, match="kind"):
        ss.read_questions(write_csv(tmp_path / "c.csv", [["q1", "x", "g.refunds", "medium"]]), ids)
    with pytest.raises(ss.EvalError, match="no question covers g.calendar"):
        ss.read_questions(write_csv(tmp_path / "d.csv", [["q1", "x", "g.refunds", "easy"]]), ids)
    with pytest.raises(ss.EvalError, match="empty"):
        ss.read_questions(write_csv(tmp_path / "e.csv", [["q1", "x", " ; ", "easy"]]), ids)


def test_cosine():
    assert ss.cosine([1, 0], [1, 0]) == pytest.approx(1)
    assert ss.cosine([1, 0], [0, 1]) == 0
    assert ss.cosine([0, 0], [1, 0]) == 0


def test_bm25_prefers_the_profile_with_the_words_and_splits_snake_case():
    bm = ss.Bm25({p["id"]: p["text"] for p in PROFILES} | {"g.x": "refund_amount"})
    ids = ["g.refunds", "g.calendar", "g.orders", "g.x"]
    assert ss.rank_bm25(bm, ids, "weekend holiday")[0] == "g.calendar"
    assert "g.x" in ss.rank_bm25(bm, ids, "amount")[:2]          # refund_amount -> refund, amount
    assert ss.rank_bm25(bm, ids, "zzz") == sorted(ids)             # no word matches: id order


def test_vector_ranking_and_best_rank():
    ranking = ss.rank_vector(PROFILES, [0.1, 0.2, 0.9])
    assert ranking == ["g.orders", "g.calendar", "g.refunds"]
    assert ss.best_rank(ranking, ["g.refunds", "g.calendar"]) == 2
    assert ss.best_rank(ranking, ["g.refunds"]) == 3


def test_run_computes_recall_and_mrr_by_kind():
    questions = [
        {"id": "q1", "question": "refund money back", "right": ["g.refunds"], "kind": "easy"},
        {"id": "q2", "question": "weekend", "right": ["g.refunds"], "kind": "hard"},
    ]
    vecs = {"refund money back": [1, 0, 0], "weekend": [0, 1, 0.5]}
    rows, summary = ss.run(questions, PROFILES, lambda text: vecs[text])
    assert [r["vector_rank"] for r in rows] == [1, 3]
    v = summary["vector"]
    assert v["overall"]["recall@1"] == 0.5 and v["overall"]["recall@5"] == 1.0
    assert v["overall"]["mrr"] == pytest.approx((1 + 1 / 3) / 2)
    assert v["easy"]["recall@1"] == 1.0 and v["hard"]["recall@1"] == 0.0
    assert summary["bm25"]["easy"]["recall@1"] == 1.0
    assert rows[0]["vector_top5"].split(";")[0] == "g.refunds"


def test_metrics_of_no_rows_is_zero():
    assert ss.metrics([], "vector")["mrr"] == 0.0


def test_write_outputs(tmp_path):
    questions = [{"id": "q1", "question": "refund money back", "right": ["g.refunds"],
                  "kind": "easy"}]
    rows, summary = ss.run(questions, PROFILES, lambda text: [1, 0, 0])
    csv_path, md_path = ss.write_outputs(rows, summary, tmp_path / "out", "titan")
    assert next(csv.DictReader(csv_path.open()))["vector_rank"] == "1"
    md = md_path.read_text()
    assert "| vector | overall | 1 | 1.00 | 1.00 | 1.000 |" in md
    assert "misses in the top 5: 0" in md
