"""scripts/land_returns.py: returns_refunds as MySQL-style DMS files."""

from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

import pyarrow as pa

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
import land_returns as lr  # noqa: E402

NOW = datetime(2026, 12, 12, 1, 0, 0)


def test_mysql_layout_keeps_tinyint_and_uses_utc_timestamps():
    schema = lr.returns_schema()
    assert schema.names[0] == "Op" and schema.names[1] == "_dms_change_ts"
    assert schema.names[-1] == "_dms_change_seq"
    assert schema.field("rtn_flg_1").type == pa.int8()  # MySQL tinyint stays int8 (Postgres: int16)
    assert schema.field("return_ts").type == pa.timestamp("us", tz="UTC")
    assert schema.field("refund_amount").type == pa.float64()


def test_files_start_when_returns_start_and_carry_dms_columns():
    files = lr.day_files(3, seed=42, scale="tiny", start=lr.DEFAULT_START, days=12, now=NOW)
    assert files, "returns appear within the first days"
    days = [f[0] for f in files]
    assert days == sorted(days) and days[0] >= 3  # none before the first return
    for _, key, table, counts in files:
        assert key.startswith("dms/returns/returns_refunds/") and "-landed-day" in key
        assert table.schema.equals(lr.returns_schema())
        assert table.num_rows == sum(counts)
        assert set(table.column("Op").to_pylist()) <= {"I", "U", "D"}
