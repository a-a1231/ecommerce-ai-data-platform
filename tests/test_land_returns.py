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


def test_only_day_keeps_one_day_even_past_the_usual_range():
    kw = dict(seed=42, scale="tiny", start=lr.DEFAULT_START, days=12, now=NOW)
    allf = lr.day_files(3, **kw)
    one = lr.day_files(3, only_day=allf[0][0], **kw)
    assert [f[0] for f in one] == [allf[0][0]]
    assert one[0][1] == allf[0][1] and one[0][2].equals(allf[0][2])  # same file as the full run
    later = lr.day_files(3, only_day=8, **kw)  # base_day + 2 is 5; day 8 is still simulated
    assert [f[0] for f in later] == [8]
