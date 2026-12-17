"""Training set (glue/training_set.py): the label rule, the AS-OF join, the leakage check, the
checksum. Local Spark; the Iceberg parts (snapshots, writes) are replaced. In CI a skipped Spark
test fails."""

from __future__ import annotations

import json
import os
import sys
import time
from datetime import date, datetime
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "glue"))

import training_set as ts  # noqa: E402


def day(n):
    return date(2026, 10, n)


def eod(n):
    """The end of New York day 2026-10-n in UTC (October: UTC-4)."""
    return datetime(2026, 10, n + 1, 3, 59, 59, 999000)


@pytest.fixture(scope="module")
def spark():
    pyspark_sql = pytest.importorskip("pyspark.sql")
    old_tz = os.environ.get("TZ")
    os.environ["TZ"] = "UTC"
    time.tzset()
    session = None
    try:
        session = (pyspark_sql.SparkSession.builder.master("local[1]").appName("training-tests")
                   .config("spark.sql.session.timeZone", "UTC")
                   .config("spark.sql.shuffle.partitions", "2")
                   .config("spark.ui.enabled", "false").getOrCreate())
        yield session
    finally:
        if session is not None:
            session.stop()
        if old_tz is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = old_tz
        time.tzset()


def features_df(spark, rows):
    """rows: (customer_id, day number)"""
    return spark.createDataFrame([(c, day(d)) for c, d in rows],
                                 "customer_id string, feature_date date")


def orders_df(spark, rows):
    """rows: (customer_id, order day number, counts_for_revenue)"""
    return spark.createDataFrame([(c, day(d), k) for c, d, k in rows],
                                 "customer_id string, order_day date, counts_for_revenue boolean")


STORE = ("customer_id string, event_time string, order_count_30d bigint, "
         "avg_order_value_90d double, return_rate_90d double, days_since_last_order bigint, "
         "api_invocation_time timestamp, is_deleted boolean")


def iso(ts_):
    return f"{ts_:%Y-%m-%dT%H:%M:%S}.{ts_.microsecond // 1000:03d}Z"


def store_df(spark, rows):
    """rows: (customer_id, day number the event is the end of, order_count, api_invocation hour,
    is_deleted)"""
    data = [(c, iso(eod(d)), n, float(n), None, 0, datetime(2026, 12, 16, h), dele)
            for c, d, n, h, dele in rows]
    return spark.createDataFrame(data, STORE)


# ---------- plain Python ----------


def test_the_range_is_every_day_with_three_days_after_it():
    assert ts.plan_range(None, None, day(1), day(6), day(6)) == (day(1), day(3))
    assert ts.plan_range(None, None, day(1), day(2), day(6)) == (day(1), day(2))
    assert ts.plan_range(day(2), day(3), day(1), day(6), day(6)) == (day(2), day(3))
    assert ts.plan_range(None, None, None, None, None) is None
    assert ts.plan_range(day(5), None, day(1), day(6), day(6)) is None  # start after the limit
    with pytest.raises(ts.TrainingSetError, match="labels need order days up to"):
        ts.plan_range(None, day(4), day(1), day(6), day(6))


def test_args():
    args = ts.parse_args(["--start_date", "2026-10-01", "--JOB_NAME", "x"])
    assert args.start_date == day(1) and args.verify_run is None
    assert args.gold_bucket == "edp-beta-gold-496744632397"
    assert ts.parse_args(["--verify_run", "r1"]).verify_run == "r1"
    with pytest.raises(ValueError):
        ts.parse_args(["--verify_run", "r1", "--start_date", "2026-10-01"])
    with pytest.raises(ValueError):
        ts.parse_args(["--start_date", "2026-10-03", "--end_date", "2026-10-02"])


def test_compare_names_every_difference():
    record = {"checksums": {"labels": [3, "10"], "training": [2, "20"]}}
    assert ts.compare(record, (3, "10"), (2, "20"), (3, "10"), (2, "20")) == []
    failures = ts.compare(record, (3, "11"), (2, "20"), (3, "10"), (1, "20"))
    assert len(failures) == 2 and "labels: rebuilt" in failures[0]
    assert "training: the written snapshot" in failures[1]


class FakeS3:
    class exceptions:  # noqa: N801
        class NoSuchKey(Exception):
            pass

    def __init__(self):
        self.objects = {}

    def put_object(self, Bucket, Key, Body, **kw):  # noqa: N803
        self.objects[(Bucket, Key)] = Body

    def get_object(self, Bucket, Key):  # noqa: N803
        if (Bucket, Key) not in self.objects:
            raise self.exceptions.NoSuchKey()
        return {"Body": type("B", (), {"read": lambda s, b=self.objects[(Bucket, Key)]: b})()}


def test_the_run_record_round_trips_under_features_runs():
    s3 = FakeS3()
    args = ts.parse_args([])
    record = ts.run_record("r1", args, day(1), day(3), {"store": {"table": "t", "snapshot_id": 7}},
                           day(6), {"deleted": 1, "no_record": 0}, {"labels": 3, "training": 2},
                           {"labels": (3, "10"), "training": (2, "20")},
                           {"labels": {"table": "l", "snapshot_id": 8}})
    key = ts.put_record(s3, "gold", record)
    assert key == "features/_runs/r1.json"
    back = ts.get_record(s3, "gold", "r1")
    assert back["inputs"]["store"]["snapshot_id"] == 7 and back["checksums"]["labels"] == [3, "10"]
    assert (back["start_date"], back["end_date"]) == ("2026-10-01", "2026-10-03")
    with pytest.raises(ts.TrainingSetError, match="no run record"):
        ts.get_record(s3, "gold", "nope")


# ---------- Spark: labels ----------


def test_the_label_rule_counts_orders_on_d_plus_1_to_3_only(spark):
    features = features_df(spark, [("on_d", 1), ("d1", 1), ("d3", 1), ("d4", 1), ("none", 1),
                                   ("cancelled", 1), ("", 1), ("  ", 1)])
    orders = orders_df(spark, [("on_d", 1, True),  # the day itself: not in D+1..D+3
                               ("d1", 2, True), ("d3", 4, True),  # D+1 and D+3 count
                               ("d4", 5, True),  # D+4: too late
                               ("cancelled", 2, False),  # not a counted order
                               ("", 2, True)])
    labels = ts.build_labels(spark, features, orders, day(1), day(1))
    got = {r["customer_id"]: r["label"] for r in labels.collect()}
    assert got == {"on_d": 0, "d1": 1, "d3": 1, "d4": 0, "none": 0, "cancelled": 0}  # no blank ids
    assert {r["label_time"] for r in labels.collect()} == {eod(4)}  # the end of D+3


def test_labels_cover_only_the_range_and_one_row_per_customer_day(spark):
    features = features_df(spark, [("A", 1), ("A", 2), ("A", 3), ("B", 2)])
    orders = orders_df(spark, [("A", 3, True), ("A", 4, True), ("A", 4, True)])  # two on one day
    labels = ts.build_labels(spark, features, orders, day(2), day(3))
    got = sorted((r["customer_id"], r["feature_date"], r["label"]) for r in labels.collect())
    assert got == [("A", day(2), 1), ("A", day(3), 1), ("B", day(2), 0)]


# ---------- Spark: the AS-OF join ----------


def labels_for(spark, rows):
    return ts.build_labels(spark, features_df(spark, rows), orders_df(spark, []),
                           day(1), day(9))


def test_asof_takes_the_latest_record_up_to_the_end_of_d_and_ignores_a_future_one(spark):
    labels = labels_for(spark, [("A", 2)])
    store = store_df(spark, [("A", 1, 10, 1, False),  # an older day
                             ("A", 2, 20, 1, False),  # the end of D: the one to take
                             ("A", 3, 99, 1, False)])  # planted: after D, must never be seen
    training, drops = ts.build_training(spark, labels, store)
    ((row,),) = [[r.asDict() for r in training.collect()]]
    assert row["order_count_30d"] == 20 and row["feature_event_time"] == eod(2)
    assert drops == {"deleted": 0, "no_record": 0}


def test_asof_falls_back_to_an_older_record_when_the_day_has_none(spark):
    labels = labels_for(spark, [("A", 3)])
    training, _ = ts.build_training(spark, labels, store_df(spark, [("A", 1, 10, 1, False)]))
    assert [r["feature_event_time"] for r in training.collect()] == [eod(1)]


def test_a_latest_record_that_is_a_delete_gives_no_row_and_is_counted(spark):
    labels = labels_for(spark, [("A", 2), ("B", 2), ("C", 2)])
    store = store_df(spark, [("A", 1, 10, 1, False), ("A", 2, 0, 1, True),  # deleted at end of D
                             ("B", 2, 5, 1, False), ("B", 3, 0, 1, True),  # deleted AFTER D
                             ("C", 3, 7, 1, False)])  # nothing up to the end of D
    training, drops = ts.build_training(spark, labels, store)
    assert {r["customer_id"] for r in training.collect()} == {"B"}  # B's later delete is ignored
    assert drops == {"deleted": 1, "no_record": 1}


def test_the_store_is_deduplicated_to_the_latest_api_invocation_time(spark):
    labels = labels_for(spark, [("A", 2)])
    store = store_df(spark, [("A", 2, 111, 1, False),  # the first write
                             ("A", 2, 222, 5, False),  # written again later: wins
                             ("A", 2, 333, 3, False)])
    training, _ = ts.build_training(spark, labels, store)
    assert [r["order_count_30d"] for r in training.collect()] == [222]
    # a delete written later than the put of the same event_time also wins (that is the latest)
    store = store_df(spark, [("A", 2, 5, 1, False), ("A", 2, 0, 4, True)])
    training, drops = ts.build_training(spark, labels, store)
    assert training.count() == 0 and drops["deleted"] == 1


def test_training_columns_and_types(spark):
    labels = labels_for(spark, [("A", 1)])
    training, _ = ts.build_training(spark, labels, store_df(spark, [("A", 1, 4, 1, False)]))
    assert training.columns == list(ts.TRAINING_COLUMNS)
    assert dict(training.dtypes) == {
        "customer_id": "string", "feature_date": "date", "order_count_30d": "int",
        "avg_order_value_90d": "double", "return_rate_90d": "double",
        "days_since_last_order": "int", "feature_event_time": "timestamp",
        "label_time": "timestamp", "label": "int"}


# ---------- Spark: the checks ----------


def good(spark):
    labels = ts.build_labels(spark, features_df(spark, [("A", 1), ("B", 1), ("C", 1)]),
                             orders_df(spark, [("A", 2, True)]), day(1), day(1))
    store = store_df(spark, [("A", 1, 1, 1, False), ("B", 1, 2, 1, False), ("C", 1, 0, 1, True)])
    training, drops = ts.build_training(spark, labels, store)
    return labels, training, drops


def test_the_checks_pass_on_a_good_build(spark):
    labels, training, drops = good(spark)
    assert drops == {"deleted": 1, "no_record": 0} and training.count() == 2
    assert ts.check_failures(spark, labels, training, drops) == []


def test_the_leakage_check_fails_on_a_row_from_after_the_end_of_d(spark):
    labels, training, drops = good(spark)
    bad = training.selectExpr(
        "customer_id", "feature_date", "order_count_30d", "avg_order_value_90d",
        "return_rate_90d", "days_since_last_order",
        "CASE WHEN customer_id = 'A' THEN feature_event_time + INTERVAL 1 DAY "
        "ELSE feature_event_time END AS feature_event_time", "label_time", "label")
    failures = ts.check_failures(spark, labels, bad, drops)
    assert len(failures) == 1
    assert "1 training row(s) with feature_event_time > end of D" in failures[0]
    late = training.selectExpr("customer_id", "feature_date", "order_count_30d",
                               "avg_order_value_90d", "return_rate_90d", "days_since_last_order",
                               "feature_event_time", "feature_event_time AS label_time", "label")
    assert any("end of D >= label_time" in f for f in ts.check_failures(spark, labels, late, drops))


def test_duplicates_missing_rows_and_bad_labels_are_failures(spark):
    labels, training, drops = good(spark)
    doubled = training.unionByName(training.limit(1))
    failures = ts.check_failures(spark, labels, doubled, drops)
    assert any("not unique" in f for f in failures)
    assert any("training rows != " in f for f in failures)  # rows must equal labels - drops
    assert any("not unique" in f for f in ts.check_failures(
        spark, labels.unionByName(labels.limit(1)), training, drops))
    wrong = training.selectExpr("customer_id", "feature_date", "order_count_30d",
                                "avg_order_value_90d", "return_rate_90d", "days_since_last_order",
                                "feature_event_time", "label_time", "2 AS label")
    assert any("not 0 or 1" in f for f in ts.check_failures(spark, labels, wrong, drops))


def test_the_checksum_ignores_row_order_and_sees_any_change(spark):
    cols = ("customer_id", "feature_date", "label_time", "label")
    labels = ts.build_labels(spark, features_df(spark, [("A", 1), ("B", 1), ("C", 2)]),
                             orders_df(spark, [("A", 2, True)]), day(1), day(2))
    one = ts.checksum(labels, cols)
    assert one[0] == 3
    assert ts.checksum(labels.orderBy("customer_id", ascending=False), cols) == one
    assert ts.checksum(labels.coalesce(1), cols) == one
    flipped = labels.selectExpr("customer_id", "feature_date", "label_time",
                                "CASE WHEN customer_id = 'B' THEN 1 ELSE label END AS label")
    assert ts.checksum(flipped, cols) != one
    assert ts.checksum(labels.limit(2), cols)[0] == 2
    assert ts.checksum(labels.where("1 = 0"), cols) == (0, "0")


# ---------- the job: nothing is written when a check fails ----------


@pytest.fixture
def job(spark, monkeypatch):
    """build() with the Iceberg reads and writes replaced by local frames and a recorder."""
    s3 = FakeS3()
    monkeypatch.setattr("boto3.client", lambda *a, **k: s3)
    state = {"written": [], "stopped": []}
    monkeypatch.setattr(ts, "input_tables", lambda stage: {
        "features": "f", "orders": "o", "store": "s"})
    monkeypatch.setattr(ts, "current_snapshot", lambda spark_, table: 42)
    state["dfs"] = {}

    def fake_write(spark_, db, table, df, loc, start, end):
        state["written"].append((table, start, end, df.count()))
        state["dfs"][table] = df.localCheckpoint()  # what the table would hold

    monkeypatch.setattr(ts, "write", fake_write)
    monkeypatch.setattr(ts, "read_at",
                        lambda spark_, table, sid: state["dfs"][table.split(".")[-1]])
    monkeypatch.setattr(ts, "stop_spark", state["stopped"].append)
    monkeypatch.setattr(ts, "build_session", lambda bucket: spark)
    state["s3"] = s3
    state["frames"] = {
        "features": features_df(spark, [("A", 1), ("B", 1), ("C", 1), ("A", 2)]),
        "orders": orders_df(spark, [("A", 2, True), ("B", 5, True), ("A", 6, True)]),
        "store": store_df(spark, [("A", 1, 1, 1, False), ("B", 1, 2, 1, False),
                                  ("C", 1, 0, 1, True), ("A", 2, 3, 1, False)]),
    }
    monkeypatch.setattr(ts, "read_inputs", lambda spark_, tables, snapshots=None: (
        state["frames"], {n: {"table": n, "snapshot_id": 42} for n in tables}))
    return state


def test_a_good_run_writes_labels_then_training_then_the_record(job, capsys):
    ts.run(ts.parse_args(["--stage", "beta"]))
    # latest order day is 6, so days 1..3 qualify; the features have days 1 and 2
    assert [(t, s, e) for t, s, e, _ in job["written"]] == [
        ("customer_labels", day(1), day(2)), ("customer_training_set", day(1), day(2))]
    assert [n for _, _, _, n in job["written"]] == [4, 3]  # 4 labels; C's delete drops one
    ((bucket, key),) = job["s3"].objects
    assert key.startswith("features/_runs/") and bucket == "edp-beta-gold-496744632397"
    record = json.loads(job["s3"].objects[(bucket, key)])
    assert record["drops"] == {"deleted": 1, "no_record": 0}
    assert record["rows"] == {"labels": 4, "training": 3}
    assert record["outputs"]["training"]["snapshot_id"] == 42
    out = capsys.readouterr().out
    assert "checks done: 0 failure(s)" in out and "RUN ID: " in out
    assert len(job["stopped"]) == 1


def test_a_failed_check_writes_nothing_logs_it_and_stops_spark(job, capsys, monkeypatch):
    real = ts.build_training

    def leaky(spark_, labels, store):  # a join that looks past the end of D
        training, drops = real(spark_, labels, store)
        return training.selectExpr(
            "customer_id", "feature_date", "order_count_30d", "avg_order_value_90d",
            "return_rate_90d", "days_since_last_order",
            "feature_event_time + INTERVAL 2 DAY AS feature_event_time", "label_time",
            "label"), drops

    monkeypatch.setattr(ts, "build_training", leaky)
    with pytest.raises(ts.TrainingSetError):
        ts.run(ts.parse_args(["--stage", "beta"]))
    out = capsys.readouterr().out
    assert job["written"] == [] and job["s3"].objects == {}
    assert "CHECK FAILED: 3 training row(s) with feature_event_time > end of D" in out
    assert "FAILED: TrainingSetError" in out and len(job["stopped"]) == 1


def test_verify_rebuilds_from_the_record_and_writes_nothing(job, capsys):
    ts.run(ts.parse_args(["--stage", "beta"]))
    ((bucket, key),) = job["s3"].objects
    run_id = key.split("/")[-1][:-5]
    written = list(job["written"])
    ts.run(ts.parse_args(["--verify_run", run_id]))
    assert job["written"] == written and len(job["s3"].objects) == 1  # nothing new
    assert "VERIFY OK" in capsys.readouterr().out


def test_verify_fails_when_an_input_changed(job, capsys, spark):
    ts.run(ts.parse_args(["--stage", "beta"]))
    ((bucket, key),) = job["s3"].objects
    run_id = key.split("/")[-1][:-5]
    # a different order history: the labels differ, so does their checksum
    job["frames"]["orders"] = orders_df(spark, [("B", 2, True), ("B", 5, True), ("A", 6, True)])
    with pytest.raises(ts.TrainingSetError, match="rebuilt"):
        ts.run(ts.parse_args(["--verify_run", run_id]))
    assert "VERIFY FAILED: labels: rebuilt" in capsys.readouterr().out


def test_verify_fails_when_the_written_snapshot_was_changed(job, capsys, spark):
    ts.run(ts.parse_args(["--stage", "beta"]))
    ((bucket, key),) = job["s3"].objects
    run_id = key.split("/")[-1][:-5]
    job["dfs"]["customer_training_set"] = job["dfs"]["customer_training_set"].where(
        "customer_id <> 'A'")  # someone edited the output
    with pytest.raises(ts.TrainingSetError, match="the written snapshot"):
        ts.run(ts.parse_args(["--verify_run", run_id]))
    assert "VERIFY FAILED: training: the written snapshot" in capsys.readouterr().out


def test_the_job_is_run_by_hand_and_is_not_in_airflow():
    for dag in (ROOT / "airflow" / "dags").glob("*.py"):
        text = dag.read_text()
        assert "training-set" not in text and "training_set" not in text, dag.name
