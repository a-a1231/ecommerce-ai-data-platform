"""Silver job: config checks (no Spark) and the steps before MERGE (local Spark).

glue/silver_load.py touches nothing at import time, so it loads without Glue or AWS. MERGE needs
Iceberg and is tested on AWS (step 2.5); here we check the rows that would go into it.
The Spark tests run only when pyspark is installed (CI fails if it is not).
"""

from __future__ import annotations

import importlib.util
import os
import time
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "glue" / "silver_load.py"
CONFIG_DIR = ROOT / "config" / "silver"
TABLES = (
    "orders", "order_items", "payments", "order_status", "products", "customers", "returns_refunds"
)


@pytest.fixture(scope="module")
def silver():
    spec = importlib.util.spec_from_file_location("silver_load_under_test", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def config(silver, table):
    return silver.parse_config((CONFIG_DIR / f"{table}.json").read_text())


# ---------- no Spark needed ----------


@pytest.mark.parametrize("table", TABLES)
def test_configs_load_and_keys_are_columns(silver, table):
    cfg = config(silver, table)
    assert cfg["table"] == table
    names = [c["name"] for c in cfg["columns"]]
    assert set(cfg["keys"]) <= set(names)
    assert len(names) == len(set(names))


def test_partitions_follow_the_brief(silver):
    assert config(silver, "orders")["partition"] == "order_ts"
    assert config(silver, "payments")["partition"] == "payment_ts"
    assert config(silver, "order_items")["partition"] is None
    assert config(silver, "order_status")["partition"] is None


def test_returns_refunds_is_partitioned_by_business_date_and_customers_is_a_dimension(silver):
    assert config(silver, "returns_refunds")["partition"] == "return_ts"
    assert config(silver, "returns_refunds")["keys"] == ["return_id"]
    assert config(silver, "customers")["partition"] is None
    assert config(silver, "customers")["keys"] == ["customer_id"]


def test_customers_keeps_only_the_pii_gold_needs(silver):
    names = {c["name"] for c in config(silver, "customers")["columns"]}
    assert {"full_name", "email"} <= names  # kept for dim_customer and its masked views
    assert not names & {"phone", "address"}  # no Gold question needs them


def test_products_is_a_config_only_dimension(silver):
    cfg = config(silver, "products")
    assert cfg["keys"] == ["product_id"]
    assert cfg["partition"] is None  # docs/standards.md S4: dimension tables have no partition
    assert cfg["dq"]["source"] == "catalog"
    assert "PARTITIONED" not in silver.table_ddl(cfg, "glue.edp_beta_silver", "s3://b/silver/products")


def test_every_config_file_is_tested():
    assert sorted(p.stem for p in CONFIG_DIR.glob("*.json")) == sorted(TABLES)


def test_table_argument_is_checked_against_the_config_files(silver):
    assert silver.parse_args(["--table", "products"]).table == "products"  # no fixed list
    silver.check_table("products", ["orders", "products"])
    with pytest.raises(ValueError, match="no config for table 'nope'"):
        silver.check_table("nope", ["orders", "products"])


def test_available_tables_lists_the_config_folder(silver, monkeypatch):
    import sys
    import types

    pages = [{"Contents": [{"Key": "_jobs/config/silver/products.json"},
                           {"Key": "_jobs/config/silver/orders.json"},
                           {"Key": "_jobs/config/silver/"},
                           {"Key": "_jobs/config/silver/notes.txt"}]}]
    paginator = MagicMock()
    paginator.paginate.return_value = pages
    client = MagicMock()
    client.get_paginator.return_value = paginator
    monkeypatch.setitem(sys.modules, "boto3", types.SimpleNamespace(client=lambda *_: client))
    assert silver.available_tables("edp-beta-silver-1") == ["orders", "products"]


def test_order_id_is_bigint_in_every_table(silver):
    for table in ("orders", "order_items", "payments", "order_status"):
        types = {c["name"]: c["type"] for c in config(silver, table)["columns"]}
        assert types["order_id"] == "bigint"


def test_orders_status_replaces_the_code_column(silver):
    cfg = config(silver, "orders")
    names = [n for n, _ in silver.silver_columns(cfg)]
    assert "status" in names
    assert "ord_sts_cd" not in names
    assert cfg["status_map"]["ord_sts_cd"] == {
        "O": "open", "C": "complete", "X": "cancelled", "R": "refunded",
    }
    assert "status" in [n for n, _ in silver.silver_columns(config(silver, "order_status"))]


def test_ddl_has_partition_location_and_meta_columns(silver):
    ddl = silver.table_ddl(
        config(silver, "orders"), "glue.edp_beta_silver",
        "s3://edp-beta-silver-496744632397/orders/",
    )
    assert "CREATE TABLE IF NOT EXISTS glue.edp_beta_silver.orders" in ddl
    assert "PARTITIONED BY (days(order_ts))" in ddl
    assert "LOCATION 's3://edp-beta-silver-496744632397/orders/'" in ddl
    for col in ("currency string", "_is_valid boolean", "_dq_reason string", "is_test boolean"):
        assert col in ddl
    items = silver.table_ddl(config(silver, "order_items"), "d", "s3://b/order_items/")
    assert "PARTITIONED BY" not in items


def test_merge_sql_is_the_agreed_one(silver):
    sql = silver.merge_sql(config(silver, "orders"), "glue.edp_beta_silver", "src")
    assert sql == (
        "MERGE INTO glue.edp_beta_silver.orders t USING src s ON t.order_id = s.order_id "
        "WHEN MATCHED AND s._op = 'D' THEN DELETE "
        "WHEN MATCHED AND s._op <> 'D' THEN UPDATE SET * "
        "WHEN NOT MATCHED AND s._op <> 'D' THEN INSERT *"
    )


def test_args_default_to_beta_and_today(silver):
    args = silver.parse_args(["--table", "orders", "--JOB_NAME", "x"])
    assert args.stage == "beta"
    assert args.silver_bucket == "edp-beta-silver-496744632397"
    assert args.as_of == datetime.now(UTC).date()


def test_run_row_has_the_counts(silver):
    row = silver.run_row(
        config(silver, "orders"), date(2026, 12, 9), datetime(2026, 12, 9, tzinfo=UTC),
        {"rows_read": 9, "duplicates_dropped": 1, "rejects": 0, "flagged": 2, "rows_in_silver": 4},
        "success",
    )
    assert row[0] == "orders" and row[3:] == (9, 1, 0, 2, 4, "success")


# ---------- need a local Spark ----------


@pytest.fixture(scope="module")
def spark():
    pyspark_sql = pytest.importorskip("pyspark.sql")
    old_tz = os.environ.get("TZ")
    os.environ["TZ"] = "UTC"  # collect() gives naive local datetimes: make that UTC
    time.tzset()
    session = None
    try:
        session = (
            pyspark_sql.SparkSession.builder.master("local[1]")
            .appName("silver-tests")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        yield session
    finally:
        if session is not None:
            session.stop()
        if old_tz is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = old_tz
        time.tzset()


ORDERS_DDL = (
    "order_id bigint, customer_id string, order_ts timestamp, total_amount double, "
    "discount_amount double, tax_amount double, shipping_amount double, is_test string, "
    "ord_sts_cd string, ord_chan_cd string, ord_ref_2 string, updated_at timestamp, "
    "_op string, _change_ts timestamp, _seq string, _ingested_at timestamp, _batch_id string"
)
T1 = datetime(2026, 12, 1, 10)
T2 = datetime(2026, 12, 2, 10)
I1 = datetime(2026, 12, 8, 7)
I2 = datetime(2026, 12, 8, 8)
I3 = datetime(2026, 12, 8, 9)


def bronze_orders(spark, rows):
    base = {
        "order_id": 1001, "customer_id": "c1", "order_ts": T1, "total_amount": 100.0,
        "discount_amount": 0.0, "tax_amount": 8.0, "shipping_amount": 5.0, "is_test": "false",
        "ord_sts_cd": "O", "ord_chan_cd": "W", "ord_ref_2": None, "updated_at": T1,
        "_op": "I", "_change_ts": T1, "_seq": None, "_ingested_at": I1, "_batch_id": "b1",
    }
    names = [f.split()[0] for f in ORDERS_DDL.split(", ")]
    data = [tuple({**base, **r}[n] for n in names) for r in rows]
    return spark.createDataFrame(data, ORDERS_DDL)


def by_key(df, key="order_id"):
    return {r[key]: r for r in df.collect()}


def pipeline(silver, df, cfg):
    good, rejects = silver.split_rejects(df, cfg, datetime(2026, 12, 9, 5, tzinfo=UTC))
    deduped = silver.drop_retry_duplicates(good, cfg)
    return deduped, silver.latest_per_key(deduped, cfg), rejects


def merge_outcome(op, in_silver):
    """What the three MERGE clauses do with one latest row (the MERGE itself runs on AWS)."""
    if in_silver:
        return "delete" if op == "D" else "update"
    return "skip" if op == "D" else "insert"


def test_replay_example_on_orders(silver, spark):
    cfg = config(silver, "orders")
    rows = [
        {"order_id": 1001, "_op": "I", "_seq": "100", "_change_ts": T1, "_ingested_at": I1},
        {"order_id": 1001, "_op": "U", "_seq": "105", "_change_ts": T2, "_ingested_at": I2,
         "discount_amount": 10.0, "ord_sts_cd": "C"},
        {"order_id": 1001, "_op": "U", "_seq": "105", "_change_ts": T2, "_ingested_at": I3,
         "discount_amount": 10.0, "ord_sts_cd": "C"},  # retry copy, ingested later
        {"order_id": 1002, "_op": "I", "_seq": "200", "_change_ts": T1},
        {"order_id": 1002, "_op": "D", "_seq": "210", "_change_ts": T2},
        {"order_id": 1003, "_op": "I", "_seq": "300", "_change_ts": T1},
        {"order_id": 1004, "_op": "I", "_seq": "400", "_change_ts": T1},
        {"order_id": 1005, "_op": "I", "_seq": "500", "_change_ts": T1},
        {"order_id": 1005, "_op": "D", "_seq": "510", "_change_ts": T2},
    ]
    bronze = bronze_orders(spark, rows)
    deduped, latest, rejects = pipeline(silver, bronze, cfg)

    assert bronze.count() - deduped.count() == 1  # only the retry copy
    assert rejects.count() == 0
    got = by_key(latest)
    assert {k: r["_op"] for k, r in got.items()} == {
        1001: "U", 1002: "D", 1003: "I", 1004: "I", 1005: "D",
    }
    assert got[1001]["_ingested_at"] == I2  # the first copy of the retry won

    cleaned = by_key(silver.clean(latest, cfg))
    assert cleaned[1001]["status"] == "complete"
    assert cleaned[1001]["discount_amount"] == Decimal("10.00")
    assert cleaned[1003]["status"] == "open"
    assert all(r["_is_valid"] for r in cleaned.values())

    before = {1001, 1002, 1003}  # Silver before: three open orders
    outcome = {k: merge_outcome(r["_op"], k in before) for k, r in cleaned.items()}
    assert outcome == {
        1001: "update", 1002: "delete", 1003: "update", 1004: "insert", 1005: "skip",
    }


def test_same_change_ts_is_broken_by_seq_length_then_text(silver, spark):
    cfg = config(silver, "orders")
    rows = [
        {"_op": "U", "_seq": "9", "_change_ts": T2, "ord_sts_cd": "O", "_ingested_at": I3},
        {"_op": "U", "_seq": "12", "_change_ts": T2, "ord_sts_cd": "C", "_ingested_at": I1},
    ]
    latest = silver.latest_per_key(bronze_orders(spark, rows), cfg).collect()
    assert [r["_seq"] for r in latest] == ["12"]  # "9" > "12" as text, but 12 is the later change
    rows = [
        {"order_id": 2, "_seq": "19", "_change_ts": T2},
        {"order_id": 2, "_seq": "21", "_change_ts": T2},
        {"order_id": 3, "_seq": None, "_change_ts": T2, "_ingested_at": I1},
        {"order_id": 3, "_seq": "5", "_change_ts": T2, "_ingested_at": I1},
    ]
    got = by_key(silver.latest_per_key(bronze_orders(spark, rows), cfg))
    assert got[2]["_seq"] == "21"
    assert got[3]["_seq"] == "5"  # NULL _seq sorts last


def test_null_seq_is_never_a_retry_duplicate(silver, spark):
    cfg = config(silver, "orders")
    rows = [
        {"_seq": None, "_ingested_at": I1},
        {"_seq": None, "_ingested_at": I2},
        {"_seq": "7", "_ingested_at": I1},
        {"_seq": "7", "_ingested_at": I3},
    ]
    kept = silver.drop_retry_duplicates(bronze_orders(spark, rows), cfg).collect()
    assert sorted((r["_seq"] or "", r["_ingested_at"]) for r in kept) == [
        ("", I1), ("", I2), ("7", I1),
    ]


def test_bronze_file_column_is_never_read(silver, spark):
    from pyspark.sql import functions as F

    cfg = config(silver, "orders")
    bronze = (
        bronze_orders(spark, [{"order_id": 1001}, {"order_id": None}])
        .withColumn("_file", F.lit("s3://x/1.parquet"))
        .withColumn("_source_system", F.lit("dms.orders"))
    )
    read = silver.select_bronze(bronze, cfg)
    assert "_file" in bronze.columns
    assert "_file" not in read.columns and "_source_system" not in read.columns
    assert set(read.columns) == set(silver.bronze_columns(cfg))
    windowed = silver.read_window(read, None, date(2026, 12, 9))
    _, latest, rejects = pipeline(silver, windowed, cfg)
    assert [r["order_id"] for r in latest.collect()] == [1001]
    (rej,) = rejects.collect()
    assert "_file" not in rej["raw_row"]
    assert "_file" not in silver.clean(latest, cfg).columns


def test_null_key_goes_to_rejects(silver, spark):
    cfg = config(silver, "orders")
    bronze = bronze_orders(spark, [{"order_id": 1001}, {"order_id": None, "customer_id": "zz"}])
    good, rejects = silver.split_rejects(bronze, cfg, datetime(2026, 12, 9, 5, tzinfo=UTC))
    assert [r["order_id"] for r in good.collect()] == [1001]
    (rej,) = rejects.collect()
    assert rej["table_name"] == "orders"
    assert "order_id" in rej["reason"]
    assert '"customer_id":"zz"' in rej["raw_row"]
    assert rej["run_time"] == datetime(2026, 12, 9, 5)


def test_bad_values_are_flagged_not_dropped(silver, spark):
    cfg = config(silver, "orders")
    rows = [
        {"order_id": 1, "total_amount": -5.0},
        {"order_id": 2, "ord_sts_cd": "Z"},
        {"order_id": 3, "is_test": "maybe"},
        {"order_id": 4},
    ]
    got = by_key(silver.clean(bronze_orders(spark, rows), cfg))
    assert len(got) == 4
    assert got[1]["_is_valid"] is False and got[1]["_dq_reason"] == "negative total_amount"
    assert got[1]["total_amount"] == Decimal("-5.00")
    assert got[2]["_is_valid"] is False and got[2]["status"] is None
    assert "unknown status code Z" in got[2]["_dq_reason"]
    assert got[3]["_is_valid"] is False and got[3]["is_test"] is None
    assert got[4]["_is_valid"] is True and got[4]["_dq_reason"] is None


def test_clean_types_and_constants(silver, spark):
    cfg = config(silver, "orders")
    got = by_key(silver.clean(bronze_orders(spark, [
        {"order_id": 1, "is_test": "true"}, {"order_id": 2, "is_test": "false"},
    ]), cfg))
    assert got[1]["is_test"] is True and got[2]["is_test"] is False
    out = silver.clean(bronze_orders(spark, [{}]), cfg)
    types = dict(out.dtypes)
    assert types["is_test"] == "boolean"
    assert types["total_amount"] == "decimal(12,2)"
    assert types["order_id"] == "bigint"
    assert "ord_sts_cd" not in out.columns
    assert out.first()["currency"] == "USD"


ORDER_STATUS_DDL = (
    "order_id string, status string, placed_at string, shipped_at string, delivered_at string, "
    "cancelled_at string, updated_at string, ost_rsn_cd string, ost_carr_cd string, "
    "_op string, _change_ts timestamp, _seq string, _ingested_at timestamp, _batch_id string"
)


def bronze_status(spark, rows):
    base = {
        "order_id": "1001", "status": "placed", "placed_at": "2026-10-03T00:37:22",
        "shipped_at": None, "delivered_at": None, "cancelled_at": None,
        "updated_at": "2026-10-03T00:37:22", "ost_rsn_cd": None, "ost_carr_cd": None,
        "_op": "I", "_change_ts": T1, "_seq": "4485500002460040664664993",
        "_ingested_at": I1, "_batch_id": "b1",
    }
    names = [f.split()[0] for f in ORDER_STATUS_DDL.split(", ")]
    return spark.createDataFrame([tuple({**base, **r}[n] for n in names) for r in rows],
                                 ORDER_STATUS_DDL)


def test_order_status_order_id_gets_the_orders_type(silver, spark):
    orders = silver.clean(bronze_orders(spark, [{}]), config(silver, "orders"))
    status = silver.clean(bronze_status(spark, [{}]), config(silver, "order_status"))
    assert dict(status.dtypes)["order_id"] == dict(orders.dtypes)["order_id"] == "bigint"
    row = status.first()
    assert row["order_id"] == 1001
    assert row["placed_at"] == datetime(2026, 10, 3, 0, 37, 22)
    assert row["_is_valid"] is True


def test_order_status_bad_timestamp_and_status_are_flagged(silver, spark):
    cfg = config(silver, "order_status")
    rows = [
        {"order_id": "1", "delivered_at": "not-a-date"},
        {"order_id": "2", "status": "teleported"},
        {"order_id": "3", "cancelled_at": ""},  # blank text is just missing
        {"order_id": "x4"},
    ]
    good, rejects = silver.split_rejects(
        bronze_status(spark, rows), cfg, datetime(2026, 12, 9, 5, tzinfo=UTC)
    )
    assert [r["raw_row"] for r in rejects.collect()][0].count("x4") == 1  # not a number: reject
    got = by_key(silver.clean(good, cfg))
    assert got[1]["_dq_reason"] == "unparseable delivered_at" and got[1]["delivered_at"] is None
    assert got[2]["_is_valid"] is False
    assert "unknown status value teleported" in got[2]["_dq_reason"]
    assert got[3]["_is_valid"] is True and got[3]["cancelled_at"] is None


def test_read_window_new_rows_plus_last_30_days(silver, spark):
    rows = [
        {"order_id": 1, "_change_ts": datetime(2026, 9, 1), "_ingested_at": datetime(2026, 12, 1)},
        {"order_id": 2, "_change_ts": datetime(2026, 9, 1),
         "_ingested_at": datetime(2026, 12, 8, 7)},
        {"order_id": 3, "_change_ts": datetime(2026, 12, 1), "_ingested_at": datetime(2026, 12, 2)},
        {"order_id": 4, "_change_ts": datetime(2026, 11, 1), "_ingested_at": datetime(2026, 12, 2)},
    ]
    bronze = bronze_orders(spark, rows)
    last = datetime(2026, 12, 8, 6)
    kept = silver.read_window(bronze, last, date(2026, 12, 9))
    assert sorted(r["order_id"] for r in kept.collect()) == [2, 3]
    assert silver.read_window(bronze, None, date(2026, 12, 9)).count() == 4  # first run: all


def test_read_day_is_one_whole_day_by_change_time(silver, spark):
    rows = [
        {"order_id": 1, "_change_ts": datetime(2026, 12, 2, 23, 59, 59)},
        {"order_id": 2, "_change_ts": datetime(2026, 12, 3, 0, 0, 0)},
        {"order_id": 3, "_change_ts": datetime(2026, 12, 3, 23, 59, 59)},
        {"order_id": 4, "_change_ts": datetime(2026, 12, 4, 0, 0, 0)},
    ]
    kept = silver.read_day(bronze_orders(spark, rows), config(silver, "orders"), date(2026, 12, 3))
    assert sorted(r["order_id"] for r in kept.collect()) == [2, 3]


def test_read_day_skips_keys_that_changed_again_later(silver, spark):
    """Order 5 is inserted on the 3rd and deleted on the 4th: replaying the 3rd must not bring it
    back. Order 6 changed only on the 3rd (and earlier): it is read."""
    rows = [
        {"order_id": 5, "_op": "I", "_change_ts": datetime(2026, 12, 3, 9)},
        {"order_id": 5, "_op": "D", "_change_ts": datetime(2026, 12, 4, 9)},
        {"order_id": 6, "_op": "U", "_change_ts": datetime(2026, 12, 3, 9)},
        {"order_id": 6, "_op": "I", "_change_ts": datetime(2026, 12, 1, 9)},
    ]
    kept = silver.read_day(bronze_orders(spark, rows), config(silver, "orders"), date(2026, 12, 3))
    assert [(r["order_id"], r["_op"]) for r in kept.collect()] == [(6, "U")]


def test_backfill_args_status_and_merge_guard(silver):
    args = silver.parse_args(["--table", "orders", "--backfill_day", "2026-12-03"])
    assert args.backfill_day == date(2026, 12, 3)
    assert silver.parse_args(["--table", "orders"]).backfill_day is None
    # The nightly read start is max(run_time) where status = 'success'; a backfill is logged
    # under another status, so it can never move that marker.
    assert silver.backfill_status(args.backfill_day) == "backfill 2026-12-03"
    assert silver.backfill_status(args.backfill_day) != "success"
    cfg = config(silver, "orders")
    nightly = silver.merge_sql(cfg, "db", "src")
    assert "_change_ts" not in nightly
    fresh = silver.merge_sql(cfg, "db", "src", newest_wins=True)
    assert fresh.count("s._change_ts >= t._change_ts") == 2  # delete and update, not insert


def test_window_keeps_a_delete_on_the_as_of_day_with_its_insert(silver, spark):
    """Beta, 11 Dec: order 6137 inserted on the 7th, deleted on the 11th (the as_of day), delete
    ingested before the last run. The window used to end before as_of, so the insert was read
    without its delete and the MERGE re-inserted the order. Both rows must be read."""
    rows = [
        {"order_id": 6137, "_op": "I", "_change_ts": datetime(2026, 12, 7, 23, 51),
         "_ingested_at": datetime(2026, 12, 7, 23, 56)},
        {"order_id": 6137, "_op": "D", "_change_ts": datetime(2026, 12, 11, 19, 26),
         "_ingested_at": datetime(2026, 12, 11, 19, 57)},
    ]
    kept = silver.read_window(bronze_orders(spark, rows), datetime(2026, 12, 11, 20, 47),
                              date(2026, 12, 11))
    cfg = config(silver, "orders")
    assert sorted(r["_op"] for r in kept.collect()) == ["D", "I"]
    latest = silver.latest_per_key(silver.drop_retry_duplicates(kept, cfg), cfg).collect()
    assert [r["_op"] for r in latest] == ["D"]  # so the MERGE deletes, never re-inserts


def test_dedupe_keeps_the_latest_record(silver, spark):
    """One order changes three times and the changes arrive out of order, plus a retry copy:
    only the latest change survives, however late an older one is ingested."""
    cfg = config(silver, "orders")
    t3 = datetime(2026, 12, 3, 10)
    rows = [
        {"order_id": 7, "_op": "U", "_seq": "30", "_change_ts": t3, "_ingested_at": I1,
         "ord_sts_cd": "C"},  # newest change, arrives first
        {"order_id": 7, "_op": "U", "_seq": "30", "_change_ts": t3, "_ingested_at": I2,
         "ord_sts_cd": "C"},  # retry copy of it
        {"order_id": 7, "_op": "U", "_seq": "20", "_change_ts": T2, "_ingested_at": I2},
        {"order_id": 7, "_op": "I", "_seq": "10", "_change_ts": T1, "_ingested_at": I3},  # oldest, arrives last
    ]
    deduped, latest, _ = pipeline(silver, bronze_orders(spark, rows), cfg)
    assert deduped.count() == 3  # only the retry copy dropped
    got = latest.collect()
    assert len(got) == 1
    assert got[0]["_seq"] == "30" and got[0]["_ingested_at"] == I1
    assert by_key(silver.clean(latest, cfg))[7]["status"] == "complete"


@pytest.mark.parametrize("first, second, winner", [
    ("I", "D", "D"),  # a delete wins a tie: MERGE removes the row
    ("U", "D", "D"),
    ("I", "U", "U"),
])
def test_same_change_ts_without_seq_is_decided_by_the_operation(
    silver, spark, first, second, winner
):
    """A DMS file without _dms_change_seq: one transaction gives every change the same time."""
    cfg = config(silver, "orders")
    # Same, older and newer ingest times: the operation ranks above _ingested_at.
    for ingested in ((I1, I1), (I2, I1), (I1, I2)):
        rows = [
            {"_op": op, "_seq": None, "_change_ts": T2,
             "_ingested_at": at}
            for op, at in zip((first, second), ingested, strict=True)
        ]
        for order in (rows, rows[::-1]):
            got = silver.latest_per_key(bronze_orders(spark, order), cfg).collect()
            assert [r["_op"] for r in got] == [winner]


def test_seq_still_decides_before_the_operation(silver, spark):
    cfg = config(silver, "orders")
    rows = [
        {"_op": "D", "_seq": "10", "_change_ts": T2},
        {"_op": "I", "_seq": "11", "_change_ts": T2},
    ]
    got = silver.latest_per_key(bronze_orders(spark, rows), cfg).collect()
    assert [(r["_op"], r["_seq"]) for r in got] == [("I", "11")]


# --- the DQ metric (sent by beta only) --------------------------------------
@pytest.mark.parametrize(
    ("argv", "sent"),
    [
        (["--dq_metrics", "true"], True),
        (["--dq_metrics", "false"], False),
        ([], True),  # no argument: the stage decides, and the default stage is beta
        (["--stage", "gamma"], False),
        (["--stage", "prod"], False),
    ],
)
def test_silver_reads_the_metric_argument(silver, argv, sent):
    assert silver.parse_args(["--table", "orders", *argv]).dq_metrics is sent


@pytest.mark.parametrize("sent", [True, False])
def test_silver_results_are_written_with_or_without_the_metric(silver, monkeypatch, sent):
    publish = MagicMock()
    monkeypatch.setattr(silver.dq_alerts, "publish", publish)
    spark = MagicMock()
    cfg = {"table": "orders", "dq": {"source": "orders"}}
    silver.write_dq_results(spark, "db", cfg, "beta", datetime(2026, 12, 11),
                            [("Rule", "warning", "Failed", "why")], sent)
    spark.createDataFrame.return_value.writeTo.assert_called_once_with("db._dq_results")
    assert publish.called is sent


def test_rollback_and_snapshot_sql_and_per_run_metrics_path(silver):
    assert silver.rollback_sql("glue.edp_beta_silver.orders", 123) == (
        "CALL glue.system.rollback_to_snapshot('edp_beta_silver.orders', 123)"
    )
    cfg = {"table": "orders"}
    a = silver.metrics_path("b", cfg, datetime(2026, 12, 12, 5, 0, 0, tzinfo=UTC))
    b = silver.metrics_path("b", cfg, datetime(2026, 12, 13, 5, 0, 0, tzinfo=UTC))
    assert a == "s3://b/_dq_metrics/orders/orders-20261212T050000Z.json"
    assert a != b  # one file per run
