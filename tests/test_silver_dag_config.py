"""airflow/dags/edp_silver_config.py: Silver tables and Bronze sources come from config/silver."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "airflow" / "dags"))
import edp_silver_config as cfg  # noqa: E402


@pytest.fixture
def real(monkeypatch):
    monkeypatch.setenv("EDP_SILVER_CONFIG_DIR", str(ROOT / "config" / "silver"))


def test_tables_are_the_config_files_sorted(real):
    files = sorted(p.stem for p in (ROOT / "config" / "silver").glob("*.json"))
    assert (
        cfg.silver_tables()
        == sorted(files)
        == [
            "customers",
            "order_items",
            "order_status",
            "orders",
            "payments",
            "products",
            "returns_refunds",
        ]
    )


def test_bronze_sources_come_from_dq_source(real):
    assert cfg.bronze_sources() == [
        "accounts",
        "catalog",
        "order_status",
        "orders",
        "payments",
        "returns",
    ]


def test_every_bronze_source_has_a_source_config(real):
    names = {
        json.loads(p.read_text())["source"] for p in (ROOT / "config" / "sources").glob("*.json")
    }
    assert set(cfg.bronze_sources()) <= names


def test_a_new_config_adds_a_table_and_a_source(tmp_path, monkeypatch):
    for table, source in (("b_table", "src_b"), ("a_table", "src_a")):
        (tmp_path / f"{table}.json").write_text(
            json.dumps({"table": table, "dq": {"source": source}})
        )
    monkeypatch.setenv("EDP_SILVER_CONFIG_DIR", str(tmp_path))
    assert cfg.silver_tables() == ["a_table", "b_table"]
    assert cfg.bronze_sources() == ["src_a", "src_b"]


def test_no_configs_fails_closed(tmp_path, monkeypatch):
    monkeypatch.setenv("EDP_SILVER_CONFIG_DIR", str(tmp_path))
    with pytest.raises(ValueError, match="no Silver configs"):
        cfg.silver_tables()
