"""scripts/discovery_time.py with made-up profiles: no AWS."""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import discovery_time as dt  # noqa: E402

PROFILES = [
    {"id": "db_silver.a", "text": "", "vector": [1, 0, 0]},
    {"id": "db_gold.z", "text": "", "vector": [0, 1, 0]},
    {"id": "db_gold.b", "text": "", "vector": [0, 0, 1]},
]


def test_catalog_order_is_database_then_table():
    order = dt.catalog_order([p["id"] for p in PROFILES])
    assert order == ["db_gold.b", "db_gold.z", "db_silver.a"]


def test_browse_steps_counts_to_the_first_right_table():
    order = dt.catalog_order([p["id"] for p in PROFILES])
    assert dt.browse_steps(order, ["db_silver.a"]) == 3
    assert dt.browse_steps(order, ["db_silver.a", "db_gold.z"]) == 2


def test_rows_and_totals_use_the_assumption_and_the_measured_search_time():
    ticks = iter([0.0, 0.5, 1.0, 1.25])  # two questions: 0.5 s and 0.25 s of search
    questions = [{"id": "q1", "question": "x", "right": ["db_silver.a"], "kind": "easy"},
                 {"id": "q2", "question": "y", "right": ["db_gold.b"], "kind": "hard"}]
    vecs = {"x": [1, 0, 0], "y": [0, 1, 0.1]}
    rows = dt.build_rows(questions, PROFILES, lambda t: vecs[t], 30, clock=lambda: next(ticks))
    assert (rows[0]["with_steps"], rows[0]["without_steps"]) == (1, 3)
    assert rows[0]["with_seconds"] == 30.5 and rows[0]["without_seconds"] == 90
    assert (rows[1]["with_steps"], rows[1]["without_steps"]) == (2, 1)  # browsing wins here
    assert rows[1]["with_seconds"] == pytest.approx(60.2, abs=0.05)
    t = dt.totals(rows)
    assert t["with_steps"]["total"] == 3 and t["without_steps"]["median"] == 2
    md = dt.summary_md(rows, 30, "titan")
    assert "Assumption, not measured" in md and "q2 (hard)" in md and "faster for 1 of 2" in md
