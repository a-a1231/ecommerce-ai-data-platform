"""eval/gate.py (Day 13, Task 10): offline, with fake runs."""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "eval"))
import compare as C  # noqa: E402
import gate  # noqa: E402
import gold_check as gc  # noqa: E402

PAIRS = [{"id": f"{c[:3]}-{i}", "category": c} for c in ("sales", "orders") for i in range(5)]
IDS = [p["id"] for p in PAIRS]


def baseline(passing):
    return {"runs": ["base"], "compare_version": C.VERSION, "total": len(PAIRS),
            "correct": len(passing), "passing": sorted(passing),
            "by_category": {c: sum(i.startswith(c[:3]) for i in passing)
                            for c in ("sales", "orders")}}


def records(passing, ids=IDS):
    return {i: {"verdict": "correct" if i in passing else "wrong",
                "attempts": [{"input_tokens": 1000, "output_tokens": 100}]} for i in ids}


def run(base, passing, ids=IDS):
    manifest = {"run_id": "new-run", "nova_calls": 12}
    return gate.evaluate(base, manifest, records(passing, ids), PAIRS)


def test_four_fewer_passes_and_five_fewer_in_total_fails():
    base = baseline(IDS)  # 5 + 5
    assert run(base, IDS[2:8])["passed"]  # 6 of 10: two fewer in each category
    result = run(base, IDS[2:7])
    assert not result["passed"]
    assert "5 correct, the baseline has 10 (at most 4 fewer is allowed)" in result["reasons"]
    assert result["regressed"] == sorted(IDS[:2] + IDS[7:]) and result["improved"] == []


def test_a_category_that_drops_by_three_fails_even_when_the_total_holds():
    base = baseline(IDS[:5] + IDS[5:7])  # sales 5, orders 2
    assert run(base, IDS[2:5] + IDS[5:])["passed"]  # sales down 2
    result = run(base, IDS[3:5] + IDS[5:])  # sales 2, orders 5: total as before
    assert result["correct"] == 7 and not result["passed"]
    assert result["reasons"] == ["sales dropped from 5 to 2"]
    assert "Accuracy gate: FAIL" in gate.summary(base, result)


def test_an_improvement_passes_and_prints_the_command_for_the_new_baseline():
    base = baseline(IDS[:7])
    text = gate.summary(base, run(base, IDS))
    assert "PASS" in text and "| **overall** | 7/10 | 10/10 | +3 |" in text
    assert "Improved: ord-2, ord-3, ord-4" in text and "Nova Pro calls: 12, cost $" in text
    assert "eval/gate.py --write-baseline new-run" in text
    assert "--write-baseline" not in gate.summary(base, run(base, IDS[:7]))


def test_an_incomplete_run_or_another_compare_rule_fails():
    assert "not complete" in run(baseline([]), [], IDS[:-1])["reasons"][0]
    old = baseline(IDS) | {"compare_version": "1"}
    assert "another compare rule" in run(old, IDS)["reasons"][0]


def test_the_committed_baseline_agrees_with_itself_and_the_answer_key():
    data = json.loads(gate.BASELINE.read_text())
    pairs = gc.load_eval()
    assert data["total"] == len(pairs) and data["correct"] == len(data["passing"])
    assert set(data["passing"]) <= {p["id"] for p in pairs}
    assert data["compare_version"] == C.VERSION
    assert data["by_category"] == {
        c: sum(p["id"] in data["passing"] for p in pairs if p["category"] == c)
        for c in gc.CATEGORIES}
