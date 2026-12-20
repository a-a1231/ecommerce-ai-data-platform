"""The lineage diagram in README.md matches the configs and the dbt models."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import lineage  # noqa: E402


def test_readme_block_is_current():
    assert lineage.main(["--check"]) == 0


def test_layers_are_connected():
    edges = set(lineage.edges())
    assert ("bronze_orders", "silver_orders") in edges
    assert ("silver_orders", "order_revenue") in edges
    assert ("order_revenue", "fact_orders") in edges
    assert ("silver_customers", "snap_customers") in edges
