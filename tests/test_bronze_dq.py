"""Bronze data quality: rules, freshness and the "check before append" order.

No AWS and no Spark: glue/bronze_dq.py is pure Python, and the Bronze job is imported with its
Glue, Spark and S3 parts replaced.
"""

from __future__ import annotations

import importlib.util
import json
import sys
import types
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock

import pytest

import bronze_dq

ROOT = Path(__file__).resolve().parents[1]
DEFAULTS = json.loads((ROOT / "config" / "dq" / "bronze.json").read_text())
NOW = datetime(2026, 12, 10, 6, 0, tzinfo=UTC)
STANDARD = ["_op", "_change_ts", "_seq", "_ingested_at", "_batch_id"]


def source_config(name):
    return json.loads((ROOT / "config" / "sources" / f"{name}.json").read_text())


def silver_config(table):
    return json.loads((ROOT / "config" / "silver" / f"{table}.json").read_text())


def expected(source, table, fmt="parquet", silver=True):
    config = source_config(source)
    inputs = next(t["inputs"] for t in config["tables"] if t["table"] == table)
    inp = next(i for i in inputs if i["format"] == fmt)
    return bronze_dq.expected_columns(
        config, table, inp, defaults=DEFAULTS,
        silver_config=silver_config(table) if silver else None,
    )  # fmt: skip


def rules(source, table, config=None):
    return bronze_dq.rules_for(config or source_config(source), table, defaults=DEFAULTS)


# ---------- rules ----------
def test_defaults():
    assert bronze_dq.settings_for({}, DEFAULTS) == {
        "not_empty": "critical",
        "freshness_hours": 26,
        "freshness_level": "warning",
    }


def test_every_table_gets_the_row_count_rule():
    ruleset, levels = rules("orders", "orders")
    assert ruleset == "Rules = [\n    RowCount > 0\n]"
    assert levels == {"RowCount > 0": "critical"}


def test_orders_parquet_columns_use_the_file_names():
    assert expected("orders", "orders") == [
        "order_id", "customer_id", "order_ts", "total_amount", "discount_amount", "tax_amount",
        "shipping_amount", "is_test", "ord_sts_cd", "ord_chan_cd", "ord_ref_2", "updated_at",
        "Op", "_dms_change_ts",
    ]  # fmt: skip  (no "status", no "currency")


def test_order_items_parquet_columns():
    assert expected("orders", "order_items") == [
        "order_item_id", "order_id", "product_id", "quantity", "unit_price", "item_disc_amt",
        "line_flg_1", "created_at", "Op", "_dms_change_ts",
    ]  # fmt: skip


@pytest.mark.parametrize("fmt", ["jsonl", "ddb_export"])
def test_json_inputs_expect_only_keys_and_required_columns(fmt):
    assert expected("order_status", "order_status", fmt) == ["order_id", "status"]


def test_required_columns_are_rule_2():
    assert DEFAULTS["required_columns"] == {
        "orders": ["order_ts", "total_amount"],
        "order_items": ["order_id", "product_id", "quantity", "unit_price"],
        "payments": ["order_id", "amount", "payment_status", "payment_ts"],
        "order_status": ["status"],
        "products": ["name", "category", "price"],
        "customers": ["region", "segment", "account_status"],
        "returns_refunds": ["order_id", "order_item_id", "return_ts", "return_type"],
    }


def test_a_rename_target_is_turned_back_into_the_bronze_name():
    cfg = {"renames": {"ord_sts_cd": "status"}, "constants": {"currency": "USD"}}
    assert bronze_dq._bronze_names(cfg, ["status", "currency"]) == ["ord_sts_cd"]


def test_a_source_without_a_silver_config_expects_no_columns():
    assert expected("catalog", "products", silver=False) == []
    assert rules("catalog", "products")[1] == {"RowCount > 0": "critical"}


def test_column_results_name_the_files_that_lack_a_column():
    rows = bronze_dq.column_results([("a", ["x", "y"], {"x", "y"}), ("b", ["x", "y"], {"x"})])
    assert rows == [
        ('ColumnExists "x"', "critical", "Passed", None),
        ('ColumnExists "y"', "critical", "Failed", "missing in b"),
    ]


def test_a_source_can_override_the_defaults():
    config = source_config("orders") | {"dq": {"not_empty": "warning", "freshness_hours": 2}}
    _, levels = rules("orders", "orders", config=config)
    assert levels == {"RowCount > 0": "warning"}
    settings = bronze_dq.settings_for(config, DEFAULTS)
    assert (settings["freshness_hours"], settings["freshness_level"]) == (2, "warning")


@pytest.mark.parametrize(
    "override", [{"freshnes_hours": 2}, {"not_empty": "off"}, {"freshness_hours": 0}]
)
def test_a_bad_override_is_refused(override):
    with pytest.raises(ValueError):
        bronze_dq.settings_for({"dq": override}, DEFAULTS)


def test_judge_fails_closed():
    levels = {"RowCount > 0": "warning", 'ColumnExists "a"': "critical"}
    rows = bronze_dq.judge([("something else", "Failed", "x")], levels)
    assert rows[0][1] == "critical"
    assert rows[1] == ("all rules evaluated", "critical", "Failed", "1 results for 2 rules")


# ---------- freshness ----------
def load(hours_ago, source="orders"):
    return {"source": source, "loaded_at": NOW - timedelta(hours=hours_ago)}


def test_freshness_passes_on_a_recent_load():
    hours, passed = bronze_dq.freshness([load(50), load(25)], "orders", NOW, 26)
    assert (hours, passed) == (25, True)


def test_freshness_fails_on_an_old_load_and_ignores_other_sources():
    loads = [load(27), load(1, source="payments")]
    assert bronze_dq.freshness(loads, "orders", NOW, 26) == (27, False)


def test_freshness_reads_naive_times_as_utc():
    naive = {"source": "orders", "loaded_at": (NOW - timedelta(hours=3)).replace(tzinfo=None)}
    assert bronze_dq.freshness([naive], "orders", NOW, 26) == (3, True)


def test_freshness_with_no_earlier_load_fails():
    assert bronze_dq.freshness([], "orders", NOW, 26) == (None, False)


# ---------- the job ----------
def load_job(monkeypatch, mock_pyspark, options=None):
    """glue/bronze_load.py with Glue, S3 and every write replaced."""
    args = {"source": "orders", "landing_bucket": "l", "bronze_bucket": "b", **(options or {})}
    utils = types.ModuleType("awsglue.utils")
    utils.getResolvedOptions = lambda argv, names: {n: args[n] for n in names}
    awsglue = types.ModuleType("awsglue")
    awsglue.utils = utils
    monkeypatch.setitem(sys.modules, "awsglue", awsglue)
    monkeypatch.setitem(sys.modules, "awsglue.utils", utils)
    if mock_pyspark:
        monkeypatch.setitem(sys.modules, "pyspark", MagicMock())
        monkeypatch.setitem(sys.modules, "pyspark.sql", MagicMock())
    else:  # real Spark, but no Iceberg session at import
        import pyspark.sql

        monkeypatch.setattr(pyspark.sql, "SparkSession", MagicMock())
    monkeypatch.setattr("boto3.client", MagicMock())
    spec = importlib.util.spec_from_file_location("bronze_dq_job", ROOT / "glue" / "bronze_load.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    module.calls = MagicMock()  # records what the job writes
    for name in ("append_to_bronze", "record_history", "record_run", "write_dq_results"):
        monkeypatch.setattr(module, name, getattr(module.calls, name))
    monkeypatch.setattr(module, "ensure_history", MagicMock())
    monkeypatch.setattr(module, "files_already_in_bronze", lambda df, table: set())
    monkeypatch.setattr(
        module, "check_freshness", lambda *_: ("Freshness <= 26h", "warning", "Failed", "old")
    )
    return module


@pytest.fixture
def job(monkeypatch):
    """The job with everything around the checks replaced too."""
    module = load_job(monkeypatch, mock_pyspark=True)
    monkeypatch.setattr(module, "load_config", lambda _s: source_config("orders"))
    monkeypatch.setattr(module, "read_config", lambda _k, optional=False: DEFAULTS)
    monkeypatch.setattr(module, "new_files", lambda inp: ["f"] if inp["system"] == "dms.orders"
                        else [])  # fmt: skip
    monkeypatch.setattr(module, "read_files", MagicMock())
    monkeypatch.setattr(module, "add_standard_columns", MagicMock())
    monkeypatch.setattr(module, "check_columns", lambda *_: [])
    return module


def written(job):
    (_source, _batch, _now, results), _ = job.calls.write_dq_results.call_args
    return results


def names(job):
    return [c[0] for c in job.calls.mock_calls]


def test_a_critical_failure_writes_results_and_nothing_else(job, monkeypatch):
    def check(_config, _defaults, table, _loaded):
        outcome = "Failed" if table == "order_items" else "Passed"
        return [("RowCount > 0", "critical", outcome, None)]

    monkeypatch.setattr(job, "check_table", check)
    with pytest.raises(bronze_dq.DataQualityError, match="order_items"):
        job.main()
    assert names(job) == ["write_dq_results"]  # no append, no history, no run row
    assert [r[0] for r in written(job)] == [None, "orders", "order_items"]


def test_warnings_load_and_are_logged(job, monkeypatch, capsys):
    monkeypatch.setattr(
        job, "check_table", lambda *_: [("RowCount > 0", "warning", "Failed", None)]
    )
    job.main()
    assert names(job)[0] == "write_dq_results"
    assert names(job).count("append_to_bronze") == 2
    assert "DQ WARNING orders.orders: RowCount > 0" in capsys.readouterr().out


def test_no_new_files_still_checks_freshness(job, monkeypatch, capsys):
    monkeypatch.setattr(job, "new_files", lambda _inp: [])
    check = MagicMock()
    monkeypatch.setattr(job, "check_table", check)
    job.main()
    check.assert_not_called()
    assert written(job) == [(None, "Freshness <= 26h", "warning", "Failed", "old")]
    assert names(job) == ["write_dq_results", "record_run"]
    assert "DQ WARNING orders.*" in capsys.readouterr().out


def test_results_are_kept_when_a_check_crashes(job, monkeypatch):
    monkeypatch.setattr(job, "check_table", MagicMock(side_effect=RuntimeError("boom")))
    with pytest.raises(RuntimeError):
        job.main()
    assert names(job) == ["write_dq_results"]


def test_a_column_failure_stops_before_the_files_are_read(job, monkeypatch):
    failed = [('ColumnExists "x"', "critical", "Failed", "missing in f")]
    monkeypatch.setattr(job, "check_columns", lambda *_: failed)
    check = MagicMock()
    monkeypatch.setattr(job, "check_table", check)
    with pytest.raises(bronze_dq.DataQualityError, match="missing in f"):
        job.main()
    job.read_files.assert_not_called()
    check.assert_not_called()
    assert names(job) == ["write_dq_results"]


# ---------- quarantine ----------
URI = "s3://edp-beta-landing-496744632397/dms/orders/orders/a.parquet"


def test_quarantine_key_keeps_the_original_path():
    assert bronze_dq.quarantine_key("orders", "orders-1", URI) == (
        "_quarantine/orders/orders-1/dms/orders/orders/a.parquet"
    )
    assert bronze_dq.split_s3("s3://b/x/a%20b.jsonl") == ("b", "x/a b.jsonl")
    with pytest.raises(ValueError):
        bronze_dq.split_s3("a.parquet")


def test_reason_records_have_run_source_file_rule_reason_and_time():
    (record,) = bronze_dq.reason_records("orders", "orders-1", [(URI, "r", "why")], NOW)
    assert record == {"run_id": "orders-1", "source": "orders", "file": URI, "rule": "r",
                      "reason": "why", "time": NOW.isoformat()}


def test_offending_files_by_column_by_table_and_none_for_freshness():
    missing = bronze_dq.missing_columns([("f1", ["a", "b"], {"a"}), ("f2", ["a"], {"a"})])
    assert missing == [("f1", 'ColumnExists "b"', 'column "b" is missing')]
    results = [
        (None, "Freshness <= 26h", "critical", "Failed", "old"),
        ("orders", 'ColumnExists "b"', "critical", "Failed", "missing in f1"),
        ("order_items", "RowCount > 0", "critical", "Failed", "empty"),
        ("orders", "RowCount > 0", "warning", "Failed", "empty"),
    ]
    got = bronze_dq.offending_files(
        results, {"orders": ["f1", "f2"], "order_items": ["i1"]},
        [("orders", *gap) for gap in missing],
    )
    assert got == [("f1", 'ColumnExists "b"', 'column "b" is missing'),
                   ("i1", "RowCount > 0", "empty")]


def test_a_critical_failure_copies_the_files_and_keeps_the_originals(job, monkeypatch):
    monkeypatch.setattr(job, "new_files", lambda inp: [URI] if inp["system"] == "dms.orders"
                        else [])  # fmt: skip
    monkeypatch.setattr(job, "check_table",
                        lambda *_: [("RowCount > 0", "critical", "Failed", None)])
    with pytest.raises(bronze_dq.DataQualityError):
        job.main()
    (copy,) = job.S3.copy_object.call_args_list
    assert copy.kwargs["CopySource"] == {
        "Bucket": "edp-beta-landing-496744632397", "Key": "dms/orders/orders/a.parquet",
    }
    assert copy.kwargs["Key"].startswith("_quarantine/orders/orders-")
    assert copy.kwargs["Key"].endswith("/dms/orders/orders/a.parquet")
    (reason,) = job.S3.put_object.call_args_list
    assert reason.kwargs["Key"].endswith("/_reason.json")
    assert json.loads(reason.kwargs["Body"])[0]["file"] == URI
    job.S3.delete_object.assert_not_called()


def test_a_failing_copy_still_raises_the_quality_error(job, monkeypatch):
    monkeypatch.setattr(job, "check_table",
                        lambda *_: [("RowCount > 0", "critical", "Failed", None)])
    job.S3.copy_object.side_effect = RuntimeError("denied")
    with pytest.raises(bronze_dq.DataQualityError):
        job.main()


def test_a_warning_quarantines_nothing(job, monkeypatch):
    monkeypatch.setattr(job, "check_table",
                        lambda *_: [("RowCount > 0", "warning", "Failed", None)])
    job.main()
    job.S3.copy_object.assert_not_called()
    job.S3.put_object.assert_not_called()


# ---------- rule 6 on real files (local Spark) ----------
@pytest.fixture(scope="module")
def spark():
    pyspark_sql = pytest.importorskip("pyspark.sql")
    session = (
        pyspark_sql.SparkSession.builder.master("local[1]")
        .appName("bronze-dq-tests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def real_job(spark, monkeypatch):
    module = load_job(monkeypatch, mock_pyspark=False)
    module.spark = spark

    def read_config(key, optional=False):
        return json.loads((ROOT / "config" / key).read_text())

    monkeypatch.setattr(module, "read_config", read_config)
    return module


def parquet(path, status_column="ord_sts_cd"):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    columns = expected("orders", "orders")
    names = [status_column if c == "ord_sts_cd" else c for c in columns]
    pq.write_table(pa.table({n: ["1"] for n in names}), path)
    return str(path)


def test_a_renamed_column_in_one_of_two_parquet_files_fails(real_job, monkeypatch, tmp_path):
    good = parquet(tmp_path / "good.parquet")
    renamed = parquet(tmp_path / "renamed.parquet", status_column="order_status_code")
    monkeypatch.setattr(real_job, "load_config", lambda _s: source_config("orders"))
    monkeypatch.setattr(
        real_job, "new_files",
        lambda inp: [good, renamed] if inp["system"] == "dms.orders" and
        inp["path"].endswith("/orders/") else [],
    )  # fmt: skip
    with pytest.raises(bronze_dq.DataQualityError, match="ord_sts_cd"):
        real_job.main()
    assert names(real_job) == ["write_dq_results"]
    (row,) = [r for r in written(real_job) if r[3] == "Failed" and r[0] == "orders"]
    assert row[1:3] == ('ColumnExists "ord_sts_cd"', "critical")
    assert "renamed.parquet" in row[4] and "good.parquet" not in row[4]


def check_jsonl(job, tmp_path, *files):
    """Rule 6 for order_status on JSON Lines files given as lists of records."""
    config = source_config("order_status")
    inp = config["tables"][0]["inputs"][0]
    paths = []
    for i, records in enumerate(files):
        path = tmp_path / f"{i}.jsonl"
        path.write_text("\n".join(json.dumps(r) for r in records))
        paths.append(str(path))
    raw = job.read_files(inp, paths)
    rows = job.check_columns(config, DEFAULTS, "order_status", [(inp, paths, raw)])
    return {rule: (outcome, detail) for rule, _, outcome, detail in rows}


PLACED = {"order_id": 1, "status": "placed", "Op": "I", "_change_ts": "2026-10-01T00:00:00Z"}
DELETE = {"order_id": 2, "Op": "D", "_change_ts": "2026-10-01T00:00:00Z"}


def test_a_jsonl_batch_without_cancelled_at_passes(real_job, tmp_path):
    result = check_jsonl(real_job, tmp_path, [PLACED, DELETE])
    assert result == {
        'ColumnExists "order_id"': ("Passed", None),
        'ColumnExists "status"': ("Passed", None),
    }


def test_a_jsonl_file_without_status_fails_and_is_named(real_job, tmp_path):
    no_status = {k: v for k, v in PLACED.items() if k != "status"}
    result = check_jsonl(real_job, tmp_path, [PLACED], [no_status])
    outcome, detail = result['ColumnExists "status"']
    assert outcome == "Failed" and "1.jsonl" in detail and "0.jsonl" not in detail
    assert result['ColumnExists "order_id"'][0] == "Passed"


def test_a_delete_only_jsonl_file_passes(real_job, tmp_path):
    result = check_jsonl(real_job, tmp_path, [DELETE])
    assert {outcome for outcome, _ in result.values()} == {"Passed"}


# ---------- the DQ metric (sent by beta only) ----------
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
def test_bronze_sends_the_metric_only_when_asked(monkeypatch, argv, sent):
    monkeypatch.setattr(sys, "argv", ["bronze_load.py", *argv])
    options = dict(zip((a.removeprefix("--") for a in argv[::2]), argv[1::2], strict=True))
    module = load_job(monkeypatch, mock_pyspark=True, options=options)
    assert module.DQ_METRICS is sent


@pytest.mark.parametrize("sent", [True, False])
def test_bronze_results_are_written_with_or_without_the_metric(job, monkeypatch, sent):
    publish = MagicMock()
    monkeypatch.setattr(job.dq_alerts, "publish", publish)
    monkeypatch.setattr(job, "DQ_METRICS", sent)
    monkeypatch.setattr(job, "check_table", lambda *_: [("Rule", "warning", "Failed", "why")])
    job.main()
    assert written(job)
    assert publish.called is sent
