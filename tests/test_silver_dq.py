"""Silver data quality (glue/silver_dq.py): the rules with local Spark and Deequ.

MERGE needs Iceberg, so it is a stand-in here: these tests check whether it is called, and run
the table checks on the frame the table would hold. The Deequ tests need pyspark, pydeequ and
the jars in vendor/jars (tests/conftest.py puts them on the classpath).
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest

import silver_dq
from tests.test_silver import (  # noqa: F401  (silver and spark are fixtures)
    TABLES,
    bronze_orders,
    config,
    silver,
    spark,
)

ROOT = Path(__file__).resolve().parents[1]
RUN_MS = 1_800_000_000_000
T1 = datetime(2026, 12, 1, 15)  # 10:00 in New York


# ---------- no Spark needed ----------


def test_vendored_files_match_their_checksums():
    lines = (ROOT / "vendor/SHA256SUMS").read_text().splitlines()
    listed = {name: digest for digest, name in (line.split() for line in lines)}
    on_disk = {p.relative_to(ROOT / "vendor").as_posix()
               for p in (ROOT / "vendor").glob("*/*")}
    assert set(listed) == on_disk
    for name, digest in listed.items():
        assert hashlib.sha256((ROOT / "vendor" / name).read_bytes()).hexdigest() == digest, name


def test_results_table_has_the_bronze_columns():
    text = (ROOT / "glue/bronze_load.py").read_text()
    ddl = text.split("DQ_DDL = (", 1)[1].split(")\n", 1)[0]
    assert "".join(part for part in ddl.split('"')[1::2]) == silver_dq.DQ_DDL


@pytest.mark.parametrize("table", TABLES)
def test_dq_sections_agree_with_the_other_configs(silver, table):  # noqa: F811
    dq = silver_dq.settings(config(silver, table))
    bronze = json.loads((ROOT / "config/dq/bronze.json").read_text())
    assert dq["required"] == bronze["required_columns"][table]
    source = json.loads((ROOT / f"config/sources/{dq['source']}.json").read_text())
    assert table in [t["table"] for t in source["tables"]]


def test_volume_bands_are_the_agreed_ones(silver):  # noqa: F811
    got = {t: tuple(config(silver, t)["dq"]["volume"][k]
                    for k in ("critical_min", "warning_min", "warning_max")) for t in TABLES}
    assert got == {
        "orders": (1000, 1500, 2500),
        "order_items": (2300, 3500, 6000),
        "payments": (1000, 1500, 2600),
        "order_status": (1000, 1500, 2500),
        # dimension: no low-volume check (0 never fires), a bulk-change guard only
        "products": (0, 0, 25),
        "customers": (0, 0, 100),
        "returns_refunds": (0, 0, 300),
    }


def test_a_bad_dq_section_is_refused(silver):  # noqa: F811
    cfg = config(silver, "orders")
    for change in ({"requird": []}, {"required": ["nope"]},
                   {"invalid_share": {"warning": 0.5, "critical": 0.1}}):
        with pytest.raises(ValueError):
            silver_dq.settings({**cfg, "dq": {**cfg["dq"], **change}})


@pytest.mark.parametrize("fails", [False, True])
def test_a_failed_check_logs_the_run_as_failed_and_stops_spark(silver, monkeypatch, fails):  # noqa: F811
    cfg = config(silver, "orders")
    session, logged, stopped = MagicMock(), [], []
    frame = MagicMock()
    frame.count.return_value = 0
    frame.cache.return_value = frame
    monkeypatch.setattr(silver, "load_config", lambda *a: cfg)
    monkeypatch.setattr(silver, "available_tables", lambda _bucket: [cfg["table"]])
    monkeypatch.setattr(silver, "build_session", lambda bucket: session)
    monkeypatch.setattr(silver, "table_exists", lambda *a: False)
    monkeypatch.setattr(silver, "ensure_tables", lambda *a: None)
    monkeypatch.setattr(silver, "select_bronze", lambda *a: frame)
    monkeypatch.setattr(silver, "read_window", lambda *a: frame)
    monkeypatch.setattr(silver, "split_rejects", lambda *a: (frame, frame))
    for step in ("drop_retry_duplicates", "latest_per_key", "clean"):
        monkeypatch.setattr(silver, step, lambda *a: frame)
    monkeypatch.setattr(silver, "record_run", lambda spark_, db, row: logged.append(row[-1]))
    monkeypatch.setattr(silver.silver_dq, "stop_spark", lambda s: stopped.append(s))
    error = silver_dq.DataQualityError("bad") if fails else None
    monkeypatch.setattr(silver.silver_dq, "checked_merge", MagicMock(side_effect=error))
    if fails:
        with pytest.raises(silver_dq.DataQualityError):
            silver.main(["--table", "orders"])
    else:
        silver.main(["--table", "orders"])
    # only a "success" row moves the read window (last_success)
    assert logged == ["failed" if fails else "success"]
    assert stopped == [session]


# ---------- need a local Spark and Deequ ----------


@pytest.fixture(scope="module")
def deequ(spark):  # noqa: F811
    pytest.importorskip("pydeequ")
    yield spark
    spark.sparkContext._gateway.shutdown_callback_server()


def orders(silver, spark, n=200, **changes):  # noqa: F811
    """n clean orders after clean(); changes={"3": {...}} overrides the row with that number."""
    rows = [{"order_id": i, "order_ts": T1, **changes.get(str(i), {})} for i in range(n)]
    return silver.clean(bronze_orders(spark, rows), config(silver, "orders")).cache()


class Run:
    """checked_merge with a stand-in for MERGE and the table."""

    def __init__(self, tmp_path, cleaned, cfg, table=None):
        self.merged, self.saved, self.error = False, [], None
        self.metrics = tmp_path / f"{cfg['table']}.json"

        def merge():
            self.merged = True

        try:
            silver_dq.checked_merge(
                cleaned, cfg, merge=merge,
                read_table=lambda: cleaned if table is None else table,
                save=self.saved.extend, metrics_path=str(self.metrics), run_ms=RUN_MS,
            )
        except silver_dq.DataQualityError as err:
            self.error = str(err)

    def failed(self):
        return {rule: level for rule, level, outcome, _ in self.saved if outcome != "Passed"}


def test_a_clean_batch_passes_and_is_merged(silver, deequ, tmp_path):  # noqa: F811
    run = Run(tmp_path, orders(silver, deequ), config(silver, "orders"))
    assert run.error is None and run.merged
    assert run.failed() == {}
    rules = [r[0] for r in run.saved]
    for rule in ('IsUnique "order_id"', 'IsComplete "total_amount"', 'IsNonNegative "tax_amount"',
                 "Invalid share <= 1%", "Invalid share <= 5%", 'IsComplete "status" (status)',
                 'AllowedValues "currency"', 'NotBlank "customer_id"',
                 'IsUnique "order_id" in table', "Rows per day >= 1000"):
        assert rule in rules, rule
    assert len(rules) == len(set(rules))
    saved = json.loads(run.metrics.read_text())
    tags = {entry["resultKey"]["tags"]["rows"] for entry in saved}
    assert tags == {"all", "written", "valid", "table"}
    assert {entry["resultKey"]["dataSetDate"] for entry in saved} == {RUN_MS}


def test_metrics_of_earlier_runs_are_kept(silver, deequ, tmp_path):  # noqa: F811
    cfg = config(silver, "orders")
    batch = orders(silver, deequ, n=5)
    path = str(tmp_path / "orders.json")
    silver_dq.check_batch(batch, cfg, path, RUN_MS)
    silver_dq.check_batch(batch, cfg, path, RUN_MS + 1)
    saved = json.loads((tmp_path / "orders.json").read_text())
    assert {entry["resultKey"]["dataSetDate"] for entry in saved} == {RUN_MS, RUN_MS + 1}


def test_one_negative_amount_in_200_stops_the_merge(silver, deequ, tmp_path):  # noqa: F811
    batch = orders(silver, deequ, **{"3": {"total_amount": -5.0}})
    assert batch.where("NOT _is_valid").count() == 1
    run = Run(tmp_path, batch, config(silver, "orders"))
    assert not run.merged  # 0.5% invalid is under the share limit; rule 3 stops it anyway
    assert run.failed() == {'IsNonNegative "total_amount"': "critical"}


def test_the_drill_file_fails_rule_3_and_names_the_negative_rows(silver, deequ, tmp_path):  # noqa: F811
    """Day 14 drill, break 1: 10 status Z and 10 negative totals in one day's orders."""
    bad = {str(i): {"ord_sts_cd": "Z"} for i in range(10)}
    bad |= {str(i): {"total_amount": -12.5} for i in range(10, 20)}
    batch = orders(silver, deequ, n=2000, **bad)
    got = offenders(silver, tmp_path, batch, config(silver, "orders"))
    assert rows_of(got, 'IsNonNegative "total_amount"') == sorted(
        (str(i), "negative total_amount") for i in range(10, 20)
    )
    assert 'IsComplete "status" (status)' in {r["rule"] for r in got}


def test_a_deleted_row_with_a_negative_amount_does_not_fail_rule_3(silver, deequ, tmp_path):  # noqa: F811
    batch = orders(silver, deequ, **{"3": {"total_amount": -5.0, "_op": "D"}})
    run = Run(tmp_path, batch, config(silver, "orders"))
    assert run.merged and run.failed() == {}


def test_between_one_and_five_percent_invalid_is_a_warning(silver, deequ, tmp_path):  # noqa: F811
    bad = {str(i): {"is_test": "maybe"} for i in range(3)}
    run = Run(tmp_path, orders(silver, deequ, n=100, **bad), config(silver, "orders"))
    assert run.merged and run.failed() == {"Invalid share <= 1%": "warning"}


def test_ten_bad_rows_in_100_stop_the_merge(silver, deequ, tmp_path):  # noqa: F811
    bad = {str(i): {"is_test": "maybe"} for i in range(10)}
    run = Run(tmp_path, orders(silver, deequ, n=100, **bad), config(silver, "orders"))
    assert not run.merged
    assert "batch not merged" in run.error and "Invalid share <= 5%" in run.error
    assert run.failed() == {"Invalid share <= 1%": "warning", "Invalid share <= 5%": "critical"}
    assert run.saved  # results are saved before the raise


def test_an_unknown_status_code_is_critical(silver, deequ, tmp_path):  # noqa: F811
    run = Run(tmp_path, orders(silver, deequ, **{"7": {"ord_sts_cd": "Z"}}),
              config(silver, "orders"))
    assert not run.merged
    assert run.failed() == {'IsComplete "status" (status)': "critical"}


def test_a_blank_customer_id_only_warns(silver, deequ, tmp_path):  # noqa: F811
    batch = orders(silver, deequ, **{"1": {"customer_id": "  "}, "2": {"customer_id": None}})
    run = Run(tmp_path, batch, config(silver, "orders"))
    assert run.error is None and run.merged
    assert run.failed() == {'NotBlank "customer_id"': "warning"}


def test_a_missing_required_value_and_a_wrong_currency_are_critical(silver, deequ, tmp_path):  # noqa: F811
    from pyspark.sql import functions as F

    batch = orders(silver, deequ, n=50, **{"4": {"total_amount": None}})
    batch = batch.withColumn(
        "currency", F.when(F.col("order_id") == 5, "EUR").otherwise(F.col("currency"))
    )
    run = Run(tmp_path, batch, config(silver, "orders"))
    assert not run.merged
    assert run.failed() == {
        'IsComplete "total_amount"': "critical", 'AllowedValues "currency"': "critical",
    }


def test_a_duplicate_key_in_the_batch_is_critical(silver, deequ, tmp_path):  # noqa: F811
    batch = orders(silver, deequ, n=20)
    run = Run(tmp_path, batch.unionByName(batch.where("order_id = 1")), config(silver, "orders"))
    assert not run.merged
    assert run.failed() == {'IsUnique "order_id"': "critical"}


def test_delete_rows_with_only_the_key_do_not_fail(silver, deequ, tmp_path):  # noqa: F811
    gone = {"_op": "D", "order_ts": None, "total_amount": None, "ord_sts_cd": None,
            "customer_id": None}
    run = Run(tmp_path, orders(silver, deequ, n=20, **{"1": gone}), config(silver, "orders"))
    assert run.merged and run.failed() == {}


def test_an_empty_batch_passes(silver, deequ, tmp_path):  # noqa: F811
    batch = orders(silver, deequ, n=5).where("order_id < 0")
    run = Run(tmp_path, batch, config(silver, "orders"))
    assert run.error is None and run.merged and run.failed() == {}


def test_a_duplicate_key_in_the_table_after_merge_fails(silver, deequ, tmp_path):  # noqa: F811
    batch = orders(silver, deequ, n=20)
    table = batch.unionByName(batch.where("order_id = 1"))
    run = Run(tmp_path, batch, config(silver, "orders"), table=table)
    assert run.merged  # found after the MERGE
    assert "the table fails" in run.error
    assert run.failed() == {'IsUnique "order_id" in table': "critical"}


def merge_with_rollback(batch, cfg, tmp_path, table, snapshot=7):
    """checked_merge with a recorded snapshot; returns (steps in order, error text)."""
    steps = []

    def run_checked():
        silver_dq.checked_merge(
            batch, cfg, merge=lambda: steps.append("merge"),
            read_table=lambda: table, save=lambda _r: None,
            metrics_path=str(tmp_path / "m.json"), run_ms=RUN_MS,
            snapshot=lambda: steps.append("snapshot") or snapshot,
            rollback=lambda snap: steps.append(f"rollback {snap}"),
        )

    try:
        run_checked()
    except silver_dq.DataQualityError as err:
        return steps, str(err)
    return steps, None


def test_a_critical_table_failure_rolls_back_to_the_snapshot_taken_before_the_merge(
        silver, deequ, tmp_path):  # noqa: F811
    batch = orders(silver, deequ, n=20)
    table = batch.unionByName(batch.where("order_id = 1"))
    steps, error = merge_with_rollback(batch, config(silver, "orders"), tmp_path, table)
    assert steps == ["snapshot", "merge", "rollback 7"]  # recorded first, undone after the merge
    assert "the table fails" in error and "rolled back to snapshot 7" in error


def test_a_clean_merge_is_not_rolled_back(silver, deequ, tmp_path):  # noqa: F811
    batch = orders(silver, deequ, n=20)
    steps, error = merge_with_rollback(batch, config(silver, "orders"), tmp_path, batch)
    assert steps == ["snapshot", "merge"] and error is None


def test_a_failed_batch_check_never_reaches_the_merge_or_the_rollback(
        silver, deequ, tmp_path):  # noqa: F811
    batch = orders(silver, deequ, n=20, **{"4": {"total_amount": None}})
    steps, error = merge_with_rollback(batch, config(silver, "orders"), tmp_path, batch)
    assert steps == [] and "batch not merged" in error


def test_a_failed_rollback_still_raises_the_dq_error(silver, deequ, tmp_path):  # noqa: F811
    batch = orders(silver, deequ, n=20)
    table = batch.unionByName(batch.where("order_id = 1"))

    def boom(_snap):
        raise RuntimeError("no such snapshot")

    with pytest.raises(silver_dq.DataQualityError, match="ROLLBACK to snapshot 7 FAILED"):
        silver_dq.checked_merge(
            batch, config(silver, "orders"), merge=lambda: None, read_table=lambda: table,
            save=lambda _r: None, metrics_path=str(tmp_path / "m.json"), run_ms=RUN_MS,
            snapshot=lambda: 7, rollback=boom)


def test_a_table_with_no_snapshot_yet_has_nothing_to_roll_back_to(silver, deequ, tmp_path):  # noqa: F811
    batch = orders(silver, deequ, n=20)
    table = batch.unionByName(batch.where("order_id = 1"))
    steps, error = merge_with_rollback(batch, config(silver, "orders"), tmp_path, table,
                                       snapshot=None)
    assert steps == ["snapshot", "merge"] and "nothing to roll back to" in error


# --- rule 11: rows per business day --------------------------------------------


def table_of_days(spark, counts):  # noqa: F811
    """A table with `rows` orders on each New York day of December 2026 in counts."""
    from pyspark.sql import functions as F

    frames, start = [], 0
    for day, rows in counts.items():
        frames.append(spark.range(start, start + rows).select(
            F.col("id").alias("order_id"),
            F.lit(datetime(2026, 12, day, 15)).alias("order_ts"),
        ))
        start += rows
    table = frames[0]
    for frame in frames[1:]:
        table = table.unionByName(frame)
    return table.cache()


def volume_run(silver, tmp_path, table, batch=None):  # noqa: F811
    return {rule: (level, outcome, detail) for rule, level, outcome, detail in
            silver_dq.check_table(table, table if batch is None else batch,
                                  config(silver, "orders"), str(tmp_path / "m.json"), RUN_MS)
            if rule.startswith("Rows per day")}


def failed_volume(got):
    return {rule: level for rule, (level, outcome, _) in got.items() if outcome != "Passed"}


def test_volume_below_the_critical_band_fails(silver, deequ, tmp_path):  # noqa: F811
    got = volume_run(silver, tmp_path, table_of_days(deequ, {1: 5, 2: 999, 3: 1800, 4: 5}))
    assert failed_volume(got) == {
        "Rows per day >= 1000": "critical", "Rows per day >= 1500": "warning",
    }
    assert got["Rows per day >= 1000"][2] == "2026-12-02: 999"


def test_volume_warnings_and_partial_end_days(silver, deequ, tmp_path):  # noqa: F811
    cfg_days = {1: 5, 2: 1200, 3: 2600, 4: 1800, 5: 5}  # first and last day are partial
    got = volume_run(silver, tmp_path, table_of_days(deequ, cfg_days))
    assert failed_volume(got) == {
        "Rows per day >= 1500": "warning", "Rows per day <= 2500": "warning",
    }


def test_only_the_days_the_batch_touched_are_counted(silver, deequ, tmp_path):  # noqa: F811
    table = table_of_days(deequ, {1: 5, 2: 10, 3: 1800, 4: 5})
    got = volume_run(silver, tmp_path, table, batch=table.where("day(order_ts) = 3"))
    assert failed_volume(got) == {}


def test_a_touched_day_with_no_rows_left_counts_zero(silver, deequ, tmp_path):  # noqa: F811
    table = table_of_days(deequ, {1: 5, 3: 1800, 4: 5})
    batch = table_of_days(deequ, {2: 1})  # day 2 was touched, nothing of it is left
    got = volume_run(silver, tmp_path, table, batch=batch)
    assert got["Rows per day >= 1000"][:2] == ("critical", "Failed")
    assert got["Rows per day >= 1000"][2] == "2026-12-02: 0"


def test_business_day_is_new_york(silver, deequ):  # noqa: F811
    ddl = "order_ts timestamp"
    rows = [(datetime(2026, 12, d, h),) for d, h in ((1, 12), (3, 4), (3, 6), (5, 12))]
    table = deequ.createDataFrame(rows, ddl)
    got = {str(r["day"]): r["rows"] for r in
           silver_dq.day_counts(table, table, "order_ts").collect()}
    assert got == {"2026-12-02": 1, "2026-12-03": 1}  # 04:00 UTC is still the day before


# --- rule 5: allowed values on every row to be written ---------------------------

GOOD_ROWS = {
    "order_status": {"status": "placed", "placed_at": "2026-10-03T00:00:00"},
    "payments": {"order_id": "1", "amount": "10.00", "payment_status": "captured",
                 "payment_ts": "2026-10-03T00:00:00"},
}


def large_batch(silver, spark, table, odd, n=8000):  # noqa: F811
    """n valid rows of a table plus one more with the changes in odd, after clean()."""
    cfg = config(silver, table)
    names = [c["name"] for c in cfg["columns"]]
    ddl = ", ".join(f"{c} string" for c in names)
    ddl += ", _op string, _change_ts timestamp, _batch_id string"

    def row(i, changes):
        values = {**GOOD_ROWS[table], cfg["keys"][0]: str(i), "_op": "U",
                  "_change_ts": T1, "_batch_id": "b1", **changes}
        return tuple(values.get(c) for c in [*names, "_op", "_change_ts", "_batch_id"])

    rows = [row(i, {}) for i in range(n)] + [row(n, odd)]
    return silver.clean(spark.createDataFrame(rows, ddl), cfg).cache()


@pytest.mark.parametrize("table, column, value", [
    ("order_status", "status", "lost"),
    ("payments", "payment_status", "chargeback"),
])
def test_one_unknown_value_in_a_large_batch_stops_the_merge(
    silver, deequ, tmp_path, table, column, value  # noqa: F811
):
    batch = large_batch(silver, deequ, table, {column: value})
    assert batch.count() == 8001 and batch.where("NOT _is_valid").count() == 1
    run = Run(tmp_path, batch, config(silver, table))
    assert not run.merged and "batch not merged" in run.error
    # rule 4 passes at this size, so rule 5 is the only thing that can catch it
    assert run.failed() == {f'AllowedValues "{column}"': "critical"}


def test_a_null_status_is_not_a_rule_5_failure(silver, deequ, tmp_path):  # noqa: F811
    batch = large_batch(silver, deequ, "order_status", {"status": None}, n=20)
    run = Run(tmp_path, batch, config(silver, "order_status"))
    assert run.failed() == {'IsComplete "status"': "critical"}  # rule 2


def test_a_delete_row_with_an_unknown_status_is_ignored(silver, deequ, tmp_path):  # noqa: F811
    batch = large_batch(silver, deequ, "order_status", {"status": "lost", "_op": "D"})
    run = Run(tmp_path, batch, config(silver, "order_status"))
    assert run.merged and run.failed() == {}


# --- the quarantined rows ------------------------------------------------------


def offenders(silver, tmp_path, batch, cfg, table=None, cap=None):  # noqa: F811
    """What checked_merge hands to quarantine, as dicts."""
    got = []

    def merge():
        pass

    try:
        silver_dq.checked_merge(
            batch, cfg, merge=merge, read_table=lambda: batch if table is None else table,
            save=lambda _results: None, quarantine=lambda rows: got.extend(rows.collect()),
            metrics_path=str(tmp_path / "m.json"), run_ms=RUN_MS,
        )
    except silver_dq.DataQualityError:
        pass
    return [r.asDict() for r in got]


def rows_of(got, rule):
    return sorted((r["key"] or "", r["reason"]) for r in got if r["rule"] == rule)


def test_required_status_and_allowed_value_offenders_are_named(silver, deequ, tmp_path):  # noqa: F811
    batch = orders(silver, deequ, n=50, **{"4": {"total_amount": None},
                                           "7": {"ord_sts_cd": "Z"}})
    got = offenders(silver, tmp_path, batch, config(silver, "orders"))
    assert rows_of(got, 'IsComplete "total_amount"') == [
        ("4", 'breaks IsComplete "total_amount"')
    ]
    assert rows_of(got, 'IsComplete "status" (status)') == [("7", "unknown status code Z")]
    assert all(r["_change_ts"] is not None for r in got)

    batch = large_batch(silver, deequ, "order_status", {"status": "lost"}, n=20)
    got = offenders(silver, tmp_path, batch, config(silver, "order_status"))
    assert rows_of(got, 'AllowedValues "status"') == [("20", "unknown status value lost")]


def test_the_critical_share_names_the_invalid_rows(silver, deequ, tmp_path):  # noqa: F811
    bad = {str(i): {"is_test": "maybe"} for i in range(10)}
    got = offenders(silver, tmp_path, orders(silver, deequ, n=100, **bad),
                    config(silver, "orders"))
    # the 1% rule is only a warning, so it quarantines nothing
    assert {r["rule"] for r in got} == {"Invalid share <= 5%"}
    assert rows_of(got, "Invalid share <= 5%") == sorted(
        (str(i), "is_test is not true or false: maybe") for i in range(10)
    )
    assert all(r["_change_ts"] is not None for r in got)


def test_the_invalid_rows_are_capped(silver, deequ):  # noqa: F811
    cfg = config(silver, "orders")
    bad = {str(i): {"total_amount": -1.0} for i in range(8)}
    batch = orders(silver, deequ, n=30, **bad)
    results = [("Invalid share <= 5%", "critical", "Failed", "x")]
    rows = silver_dq.offending_rows(silver_dq.batch_frames(batch), silver_dq.batch_rules(cfg),
                                    results, cfg["keys"], cap=3)
    assert rows.count() == 3


def test_duplicate_keys_are_listed_once_each(silver, deequ, tmp_path):  # noqa: F811
    batch = orders(silver, deequ, n=20)
    twice = batch.unionByName(batch.where("order_id in (1, 2)"))
    got = offenders(silver, tmp_path, twice, config(silver, "orders"))
    assert rows_of(got, 'IsUnique "order_id"') == [
        ("1", "2 rows with this key"), ("2", "2 rows with this key"),
    ]
    got = offenders(silver, tmp_path, batch, config(silver, "orders"), table=twice)
    assert [k for k, _ in rows_of(got, 'IsUnique "order_id" in table')] == ["1", "2"]


def test_a_volume_failure_gives_one_row_without_a_key(silver, deequ, tmp_path):  # noqa: F811
    cfg = config(silver, "orders")
    table = table_of_days(deequ, {1: 5, 2: 999, 3: 1800, 4: 5})
    results = silver_dq.check_table(table, table, cfg, str(tmp_path / "m.json"), RUN_MS)
    rows = silver_dq.offending_rows(
        {"table": table}, {"table": silver_dq.table_rules(cfg)}, results, cfg["keys"])
    (row,) = rows.collect()
    assert row["rule"] == "Rows per day >= 1000" and row["key"] is None
    assert row["reason"] == "2026-12-02: 999"


def test_offenders_are_capped_per_rule(silver, deequ):  # noqa: F811
    cfg = config(silver, "orders")
    batch = orders(silver, deequ, n=30, **{str(i): {"total_amount": None, "order_ts": None}
                                           for i in range(8)})
    rules = silver_dq.batch_rules(cfg)
    results = [(f'IsComplete "{c}"', "critical", "Failed", "x")
               for c in ("total_amount", "order_ts")]
    rows = silver_dq.offending_rows(
        silver_dq.batch_frames(batch), rules, results, cfg["keys"], cap=3)
    got = [r["rule"] for r in rows.collect()]
    assert sorted(got) == ['IsComplete "order_ts"'] * 3 + ['IsComplete "total_amount"'] * 3
    assert silver_dq.QUARANTINE_CAP == 1000


def test_no_critical_means_no_quarantine(silver, deequ, tmp_path):  # noqa: F811
    batch = orders(silver, deequ, n=20, **{"1": {"customer_id": " "}})  # a warning only
    assert offenders(silver, tmp_path, batch, config(silver, "orders")) == []


def test_a_failing_quarantine_still_raises_the_quality_error(silver, deequ, tmp_path):  # noqa: F811
    batch = orders(silver, deequ, n=20, **{"1": {"total_amount": None}})

    def broken(_rows):
        raise RuntimeError("no table")

    with pytest.raises(silver_dq.DataQualityError):
        silver_dq.checked_merge(
            batch, config(silver, "orders"), merge=lambda: None, read_table=lambda: batch,
            save=lambda _r: None, quarantine=broken, metrics_path=str(tmp_path / "m.json"),
            run_ms=RUN_MS,
        )
