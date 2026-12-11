"""scripts/inject_bad_day.py: file layout matches the real DMS CDC files; each switch shows up."""

from __future__ import annotations

import io
import sys
from datetime import UTC, date, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
import inject_bad_day as ib  # noqa: E402

from generator import bad_data  # noqa: E402
from generator.config import BadSwitch  # noqa: E402

TS = pa.timestamp("us", tz="UTC")
# Schemas of the real CDC files in the beta landing bucket (read 2026-12-11).
REAL = {
    "orders": [
        ("Op", pa.string()),
        ("_dms_change_ts", pa.string()),
        ("order_id", pa.int64()),
        ("customer_id", pa.string()),
        ("order_ts", TS),
        ("total_amount", pa.float64()),
        ("discount_amount", pa.float64()),
        ("tax_amount", pa.float64()),
        ("shipping_amount", pa.float64()),
        ("is_test", pa.string()),
        ("ord_sts_cd", pa.string()),
        ("ord_chan_cd", pa.string()),
        ("ord_ref_2", pa.string()),
        ("updated_at", TS),
        ("_dms_change_seq", pa.string()),
    ],
    "order_items": [
        ("Op", pa.string()),
        ("_dms_change_ts", pa.string()),
        ("order_item_id", pa.int64()),
        ("order_id", pa.int64()),
        ("product_id", pa.int64()),
        ("quantity", pa.int32()),
        ("unit_price", pa.float64()),
        ("item_disc_amt", pa.float64()),
        ("line_flg_1", pa.int16()),
        ("created_at", TS),
        ("_dms_change_seq", pa.string()),
    ],
    "payments": [
        ("Op", pa.string()),
        ("_dms_change_ts", pa.string()),
        ("payment_id", pa.int64()),
        ("order_id", pa.int64()),
        ("amount", pa.float64()),
        ("payment_status", pa.string()),
        ("payment_ts", TS),
        ("refund_amount", pa.float64()),
        ("pmt_mthd_cd", pa.string()),
        ("pmt_rsp_cd", pa.string()),
        ("updated_at", TS),
        ("_dms_change_seq", pa.string()),
    ],
}
NOW = datetime(2026, 12, 11, 20, 0, 0, 123456, tzinfo=UTC).replace(tzinfo=None)
START = date(2026, 10, 1)


@pytest.fixture(scope="module")
def r1():
    return ib.build_plan(1, 1, scale="tiny", days=6)  # beta "has" days 0..1; injected day 2


@pytest.fixture(scope="module")
def r2():
    return ib.build_plan(2, 1, scale="tiny", days=6)


def test_days_follow_beta():
    assert (
        ib.build_plan(1, 3, scale="tiny", days=8).day,
        ib.build_plan(2, 3, scale="tiny", days=8).day,
    ) == (4, 5)


@pytest.mark.parametrize("table", ib.DMS_PREFIX)
def test_schema_matches_real_dms_file(table, r1):
    t = ib.to_dms_table(r1.changesets[table], NOW)
    assert [(f.name, f.type) for f in t.schema] == REAL[table]
    assert t.schema.field("_dms_change_ts").nullable is False
    assert t.num_rows == sum(r1.changesets[table].counts())


@pytest.mark.parametrize("table", ib.DMS_PREFIX)
def test_file_bytes_like_dms(table, r1):
    body = ib.to_parquet_bytes(ib.to_dms_table(r1.changesets[table], NOW))
    f = pq.ParquetFile(io.BytesIO(body))
    assert f.metadata.row_group(0).column(0).compression == "UNCOMPRESSED"
    assert f.schema_arrow.metadata is None  # no embedded Arrow schema, like DMS


def test_values_look_like_dms(r1):
    t = ib.to_dms_table(r1.changesets["orders"], NOW)
    assert set(t.column("is_test").to_pylist()) <= {"true", "false"}
    assert set(t.column("Op").to_pylist()) <= {"I", "U", "D"}
    ts = t.column("_dms_change_ts").to_pylist()
    assert all(len(x) == 26 and x.startswith("2026-12-11 20:00:00.") for x in ts)
    seq = t.column("_dms_change_seq").to_pylist()
    assert len(set(seq)) == len(seq) and all(len(x) == 35 for x in seq)
    assert ts == sorted(ts)  # change order kept


def test_key_naming(r1):
    key = ib.file_key("order_items", NOW, 1)
    assert key == "dms/orders/order_items/20261211-200000123-injected-round1.parquet"
    assert ib.file_key("payments", NOW, 2).startswith("dms/payments/payments/")
    assert ib.file_key("orders", NOW, 1).startswith("dms/orders/orders/")


def test_round1_switches_show_up(r1):
    cs = r1.changesets
    ids = cs["orders"].inserts.column("order_id").to_pylist()
    assert r1.touched[BadSwitch.EMPTY_CUSTOMER_ID] >= 3
    assert (
        cs["orders"].inserts.column("customer_id").to_pylist().count("")
        == r1.touched[BadSwitch.EMPTY_CUSTOMER_ID]
    )
    assert r1.touched[BadSwitch.DUPLICATE_ID] == len(ids) - len(set(ids)) >= 3
    assert bad_data.UNKNOWN_STATUS in cs["order_status"].inserts.column("status").to_pylist()
    assert r1.touched[BadSwitch.NEW_STATUS_VALUE] >= 3
    assert r1.touched[BadSwitch.HALF_VOLUME] > 0
    clean = ib.build_plan(1, 1, scale="tiny", days=6).changesets["orders"].inserts.num_rows
    assert clean == cs["orders"].inserts.num_rows  # deterministic
    # the landed orders file carries the empty customer ids and duplicate ids
    t = ib.to_dms_table(cs["orders"], NOW)
    assert t.column("customer_id").to_pylist().count("") == r1.touched[BadSwitch.EMPTY_CUSTOMER_ID]
    assert "order_total" not in t.column_names


def test_round2_renames_column(r2):
    t = ib.to_dms_table(r2.changesets["orders"], NOW)
    assert "order_total" in t.column_names and "total_amount" not in t.column_names
    expected = [(("order_total" if n == "total_amount" else n), ty) for n, ty in REAL["orders"]]
    assert [(f.name, f.type) for f in t.schema] == expected
    assert r2.touched == {BadSwitch.RENAMED_COLUMN: t.num_rows}
    # the other tables keep their normal layout, and no round-1 switch fires on this day
    pay = ib.to_dms_table(r2.changesets["payments"], NOW)
    assert [(f.name, f.type) for f in pay.schema] == REAL["payments"]
    assert "" not in r2.changesets["orders"].inserts.column("customer_id").to_pylist()


def test_round2_continues_after_round1(r1, r2):
    """Round 2's simulation keeps round 1's half-volume day, so order ids continue from it."""
    max1 = max(r1.changesets["orders"].inserts.column("order_id").to_pylist())
    min2 = min(r2.changesets["orders"].inserts.column("order_id").to_pylist())
    assert min2 == max1 + 1


def test_dry_run_output(r1):
    out = ib.describe(r1, "edp-beta-landing-1", NOW)
    for word in ("orders", "order_items", "payments", "order_status", "injected-round1"):
        assert word in out
    for sw in ib.ROUND_SWITCHES[1]:
        assert sw.value in out


def test_only_beta_bucket():
    class Sts:
        def get_caller_identity(self):
            return {"Account": "123"}

    assert ib.landing_bucket(Sts()) == "edp-beta-landing-123"


def test_corrected_round2_orders_keep_total_amount(r2):
    fixed = ib.build_plan(2, 1, scale="tiny", days=6, corrected=True)
    t = ib.to_dms_table(fixed.changesets["orders"], NOW)
    assert [(f.name, f.type) for f in t.schema] == REAL["orders"]
    assert t.num_rows == sum(r2.changesets["orders"].counts())  # same day, same rows
    assert fixed.touched == {}
    assert ib.file_key("orders", NOW, 2, corrected=True).endswith(
        "-injected-round2-corrected.parquet"
    )


def test_corrected_writes_only_orders_file():
    class S3:
        def __init__(self):
            self.put = []

        def put_object(self, **kw):
            self.put.append(kw["Key"])

    fixed = ib.build_plan(2, 1, scale="tiny", days=6, corrected=True)
    s3 = S3()
    keys = ib.write_all(fixed, s3, "edp-beta-landing-1", NOW, corrected=True)
    assert keys == s3.put and len(keys) == 1 and keys[0].startswith("dms/orders/orders/")
