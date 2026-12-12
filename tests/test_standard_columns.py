"""Tests for the standard-column helpers in glue/bronze_load.py.

The Glue script reads its job arguments, builds an Iceberg Spark session and makes an S3 client
when it is imported. The fixture below imports it with those three things replaced, so nothing
real is touched. The Spark tests run only when pyspark is installed.
"""

from __future__ import annotations

import importlib.util
import json
import os
import sys
import time
import types
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "glue" / "bronze_load.py"
# decided now, before any stub below goes into sys.modules
HAVE_PYSPARK = importlib.util.find_spec("pyspark") is not None

JOB_ARGS = {"source": "demo", "landing_bucket": "landing-test", "bronze_bucket": "bronze-test"}


@pytest.fixture(scope="module")
def bronze():
    """glue/bronze_load.py, imported without Glue, Spark or AWS."""
    patch = pytest.MonkeyPatch()
    try:
        glue_utils = types.ModuleType("awsglue.utils")
        glue_utils.getResolvedOptions = lambda argv, names: {n: JOB_ARGS[n] for n in names}
        awsglue = types.ModuleType("awsglue")
        awsglue.utils = glue_utils
        patch.setitem(sys.modules, "awsglue", awsglue)
        patch.setitem(sys.modules, "awsglue.utils", glue_utils)

        if HAVE_PYSPARK:
            import pyspark.sql

            patch.setattr(pyspark.sql, "SparkSession", MagicMock())  # no Iceberg session at import
        else:
            patch.setitem(sys.modules, "pyspark", MagicMock())
            patch.setitem(sys.modules, "pyspark.sql", MagicMock())

        import boto3

        patch.setattr(boto3, "client", MagicMock())

        spec = importlib.util.spec_from_file_location("bronze_load_under_test", SCRIPT)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)  # not __main__, so main() does not run
    finally:
        patch.undo()
    return module


# ---------- no Spark needed ----------
@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (Decimal("12"), 12),
        (Decimal("12.0"), 12),
        (Decimal("12.50"), 12.5),
        ({"a"}, "{'a'}"),
        (b"x", "b'x'"),
    ],
)
def test_plain(bronze, value, expected):
    out = bronze._plain(value)
    assert out == expected
    assert type(out) is type(expected)


def test_export_line_to_json(bronze):
    item = {
        "cart_id": {"S": "C1"},
        "qty": {"N": "3"},
        "price": {"N": "9.99"},
        "gift": {"BOOL": True},
        "tags": {"L": [{"S": "a"}, {"N": "2"}]},
        "ship": {"M": {"city": {"S": "NYC"}, "zip": {"N": "10001"}}},
    }
    line = json.dumps({"Item": item})
    row = json.loads(bronze.export_line_to_json(line, "s3://b/x/data/1.json.gz"))
    assert row == {
        "cart_id": "C1",
        "qty": 3,
        "price": 9.99,
        "gift": True,
        "tags": ["a", 2],
        "ship": {"city": "NYC", "zip": 10001},
        "_file": "s3://b/x/data/1.json.gz",
    }


# ---------- need a local Spark ----------
NOW = datetime(2026, 12, 7, 6, 0, tzinfo=UTC)


@pytest.fixture(scope="module")
def spark():
    pyspark_sql = pytest.importorskip("pyspark.sql")
    # collect() gives naive datetimes in the machine's local time zone: make that UTC
    old_tz = os.environ.get("TZ")
    os.environ["TZ"] = "UTC"
    time.tzset()
    session = None
    try:
        session = (
            pyspark_sql.SparkSession.builder.master("local[1]")
            .appName("bronze-tests")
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


def add(bronze, df, inp, files=("s3://landing-test/dms/x/1.parquet",)):
    return bronze.add_standard_columns(df, inp, list(files), "demo-batch", NOW)


def test_op_column_becomes_op(bronze, spark, monkeypatch):
    monkeypatch.setattr(bronze, "export_time", lambda _f: "2026-10-01T00:00:00Z")
    df = spark.createDataFrame([("a", "I"), ("b", "D")], "id string, Op string")
    inp = {"system": "dms.x", "op_column": "Op", "change_ts_value": "export_time"}
    out = add(bronze, df, inp)
    assert "Op" not in out.columns
    assert {(r.id, r._op) for r in out.collect()} == {("a", "I"), ("b", "D")}


def test_export_input_gets_op_i(bronze, spark, monkeypatch):
    monkeypatch.setattr(bronze, "export_time", lambda _f: "2026-10-01T12:30:00Z")
    df = spark.createDataFrame([("a",)], "id string")
    inp = {"system": "ddb_export.x", "op_value": "I", "change_ts_value": "export_time"}
    row = add(bronze, df, inp).collect()[0]
    assert row._op == "I"
    assert row._change_ts == datetime(2026, 10, 1, 12, 30)
    assert row._source_system == "ddb_export.x"
    assert row._batch_id == "demo-batch"


def test_change_ts_is_cast_to_timestamp(bronze, spark):
    rows = [("a", "I", "2026-10-01 08:15:00")]
    df = spark.createDataFrame(rows, "id string, Op string, ts string")
    inp = {"system": "dms.x", "op_column": "Op", "change_ts_column": "ts"}
    out = add(bronze, df, inp)
    assert dict(out.dtypes)["_change_ts"] == "timestamp"
    assert "ts" not in out.columns
    assert out.collect()[0]._change_ts == datetime(2026, 10, 1, 8, 15)


def test_seq_column_becomes_seq(bronze, spark):
    inp = {"system": "dms.x", "op_value": "I", "change_ts_column": "ts", "seq_column": "seq"}
    df = spark.createDataFrame([("a", "2026-10-01 00:00:00", 42)], "id string, ts string, seq long")
    out = add(bronze, df, inp)
    assert dict(out.dtypes)["_seq"] == "string"
    assert out.collect()[0]._seq == "42"
    assert "seq" not in out.columns

    # a file without the column gets a null, not a failure
    df = spark.createDataFrame([("a", "2026-10-01 00:00:00")], "id string, ts string")
    assert add(bronze, df, inp).collect()[0]._seq is None


def test_seq_survives_a_batch_mixing_full_load_and_cdc_files(bronze, spark, monkeypatch, tmp_path):
    """DMS full-load files have no _dms_change_seq. Read together with CDC files, the column
    must stay, whichever file Spark would otherwise take the columns from."""
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    full_load, cdc = str(tmp_path / "a-full-load.parquet"), str(tmp_path / "b-cdc.parquet")
    columns = {"id": ["full"], "Op": ["I"], "ts": ["2026-10-01 00:00:00"]}
    pq.write_table(pa.table(columns), full_load)
    pq.write_table(pa.table(columns | {"id": ["changed"], "Op": ["U"], "seq": ["105"]}), cdc)
    monkeypatch.setattr(bronze, "spark", spark)
    inp = {"system": "dms.x", "format": "parquet", "op_column": "Op",
           "change_ts_column": "ts", "seq_column": "seq"}  # fmt: skip

    for files in ([full_load, cdc], [cdc, full_load]):
        out = add(bronze, bronze.read_files(inp, files), inp, files)
        assert {r.id: r._seq for r in out.collect()} == {"full": None, "changed": "105"}


# ---------- stage ----------
def test_stage_defaults_to_beta_so_todays_runs_keep_working(bronze):
    assert bronze.STAGE == "beta"
    assert bronze.DB == "glue.edp_beta_bronze"


@pytest.mark.parametrize("stage", ["beta", "gamma", "prod"])
def test_stage_argument_picks_the_bronze_database(stage):
    """Re-run the module with --stage <stage> and read the database it would use."""
    patch = pytest.MonkeyPatch()
    try:
        patch.setattr(sys, "argv", ["bronze_load.py", "--stage", stage])
        glue_utils = types.ModuleType("awsglue.utils")
        glue_utils.getResolvedOptions = lambda argv, names: {
            n: (argv[argv.index(f"--{n}") + 1] if f"--{n}" in argv else JOB_ARGS[n]) for n in names
        }
        awsglue = types.ModuleType("awsglue")
        awsglue.utils = glue_utils
        patch.setitem(sys.modules, "awsglue", awsglue)
        patch.setitem(sys.modules, "awsglue.utils", glue_utils)
        if HAVE_PYSPARK:
            import pyspark.sql

            patch.setattr(pyspark.sql, "SparkSession", MagicMock())
        else:
            patch.setitem(sys.modules, "pyspark", MagicMock())
            patch.setitem(sys.modules, "pyspark.sql", MagicMock())
        import boto3

        patch.setattr(boto3, "client", MagicMock())
        spec = importlib.util.spec_from_file_location("bronze_load_stage", SCRIPT)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        patch.undo()
    assert module.STAGE == stage
    assert module.DB == f"glue.edp_{stage}_bronze"
    assert module.HISTORY == f"glue.edp_{stage}_bronze._load_history"


# ---------- crash window: check what is in Bronze, append the rest, then _load_history ----------
def test_load_one_checks_then_appends_then_records_history(bronze, monkeypatch):
    calls = []
    df = MagicMock()
    df.count.return_value = 3
    monkeypatch.setattr(
        bronze, "files_already_in_bronze", lambda d, t: calls.append("check") or set())
    monkeypatch.setattr(bronze, "append_to_bronze", lambda d, t: calls.append("append"))
    monkeypatch.setattr(bronze, "record_history", lambda *a: calls.append("history"))
    n = bronze.load_one(df, "src", "orders", {"system": "x"}, "b1", NOW)
    assert calls == ["check", "append", "history"] and n == 3


def test_a_file_already_in_bronze_is_recorded_but_not_appended_again(bronze, monkeypatch):
    calls = []
    df = MagicMock()
    df.count.return_value = 3
    df.where.return_value.isEmpty.return_value = True  # nothing left after dropping that file
    monkeypatch.setattr(bronze, "files_already_in_bronze", lambda d, t: {"s3://b/a"})
    monkeypatch.setattr(bronze, "append_to_bronze", lambda d, t: calls.append("append"))
    monkeypatch.setattr(bronze, "record_history", lambda *a: calls.append("history"))
    bronze.load_one(df, "src", "orders", {"system": "x"}, "b1", NOW)
    assert calls == ["history"]


def test_files_already_in_bronze_skips_a_table_that_does_not_exist_yet(bronze, monkeypatch):
    monkeypatch.setattr(bronze, "table_exists", lambda t: False)
    fake = MagicMock()
    monkeypatch.setattr(bronze, "spark", fake)
    assert bronze.files_already_in_bronze(MagicMock(), "orders") == set()
    fake.sql.assert_not_called()


def test_files_already_in_bronze_matches_files_against_snapshot_summaries(bronze, monkeypatch):
    monkeypatch.setattr(bronze, "table_exists", lambda t: True)
    fake = MagicMock()
    written = bronze.file_tags(["s3://b/o'x"])[0]
    fake.sql.return_value.collect.return_value = [{"tags": f"{written},aaaaaaaaaaaa"}]
    monkeypatch.setattr(bronze, "spark", fake)
    df = MagicMock()
    df.select.return_value.distinct.return_value.collect.return_value = [
        {"_file": "s3://b/o'x"}, {"_file": "s3://b/a"}]
    assert bronze.files_already_in_bronze(df, "orders") == {"s3://b/o'x"}
    sql = fake.sql.call_args.args[0]
    assert f"FROM {bronze.DB}.orders.snapshots" in sql
    assert "_file IN" not in sql  # never reads _file


def test_append_stores_the_files_in_the_snapshot_summary(bronze, monkeypatch):
    monkeypatch.setattr(bronze, "table_exists", lambda t: True)
    fake = MagicMock()
    fake.table.return_value.columns = ["_file"]
    fake.table.return_value.schema = []
    monkeypatch.setattr(bronze, "spark", fake)
    df = MagicMock()
    df.schema = []
    df.select.return_value.distinct.return_value.collect.return_value = [{"_file": "s3://b/a"}]
    df.select.return_value = df.select.return_value  # the final column select returns the same mock
    bronze.append_to_bronze(df, "orders")
    options = [c for c in df.select.return_value.writeTo.return_value.option.call_args_list]
    tags = ",".join(bronze.file_tags(["s3://b/a"]))
    assert options[0].args == ("snapshot-property.edp.files", tags)
