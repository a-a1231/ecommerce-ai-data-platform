"""The shipments source: a file in config/sources/ and a generator file, no Bronze job code."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock

import pyarrow.parquet as pq

import bronze_dq
from generator import shipments
from generator.cli import main

ROOT = Path(__file__).resolve().parents[1]
CONFIG = json.loads((ROOT / "config" / "sources" / "shipments.json").read_text())
INPUT = CONFIG["tables"][0]["inputs"][0]
DEFAULTS = json.loads((ROOT / "config" / "dq" / "bronze.json").read_text())


def table(day=0):
    return shipments.shipments_table(42, day, date(2026, 10, 1))


def test_the_file_has_what_the_config_names():
    t = table()
    assert t.num_rows == shipments.SHIPMENTS_PER_FILE
    for name in (INPUT["op_column"], INPUT["change_ts_column"], INPUT["seq_column"],
                 *CONFIG["tables"][0]["keys"], "order_id", "carrier", "shipped_at",
                 "delivered_at", "status"):
        assert name in t.column_names, name
    assert INPUT["path"] == shipments.PREFIX and shipments.file_key(3).startswith(INPUT["path"])
    assert len(set(t["shipment_id"].to_pylist())) == t.num_rows
    assert t.equals(table()) and not t.equals(table(1))


def test_only_delivered_shipments_have_a_delivery_time():
    for row in table().to_pylist():
        assert (row["delivered_at"] is None) == (row["status"] == "in_transit")
        assert row["delivered_at"] is None or row["delivered_at"] > row["shipped_at"]


def test_the_config_gets_the_row_count_rule_and_its_own_settings():
    _, levels = bronze_dq.rules_for(CONFIG, "shipments", defaults=DEFAULTS)
    assert levels == {"RowCount > 0": "critical"}
    assert bronze_dq.settings_for(CONFIG, DEFAULTS)["freshness_level"] == "warning"


def test_dry_run_writes_one_local_file(tmp_path, capsys):
    assert main(["--shipments", "--dry-run", "--out", str(tmp_path)]) == 0
    files = list(tmp_path.rglob("*.parquet"))
    landed = [f.relative_to(tmp_path / "landing").as_posix() for f in files]
    assert landed == [shipments.file_key(0)]
    assert pq.read_table(files[0]).num_rows == shipments.SHIPMENTS_PER_FILE
    assert "100 rows" in capsys.readouterr().out


def test_write_lands_in_beta_only():
    s3, sts = MagicMock(), MagicMock()
    sts.get_caller_identity.return_value = {"Account": "111111111111"}
    where = shipments.land(table(), 0, s3=s3, sts=sts)
    bucket = "edp-beta-landing-111111111111"
    assert where == f"s3://{bucket}/{shipments.file_key(0)}"
    assert s3.put_object.call_args.kwargs["Bucket"] == bucket


def test_shipments_needs_one_mode():
    assert main(["--shipments"]) == 2
    assert main(["--shipments", "--dry-run", "--write"]) == 2
