"""Feature Store ingest (glue/feature_ingest.py): the records, the order, the delete rule, the
watermark. Local Spark and a fake runtime client; no AWS. In CI a skipped Spark test fails."""

from __future__ import annotations

import ast
import json
import os
import sys
import time
from datetime import date
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "glue"))

import feature_ingest as fi  # noqa: E402


def day(n):
    return date(2026, 10, n)


# ---------- plain Python ----------


def test_the_groups_and_types_are_the_ones_the_stack_creates():
    # read from the stack's source: the CDK libraries are not installed in the tests job
    tree = ast.parse((ROOT / "infra/stacks/lakehouse.py").read_text())
    FEATURE_GROUPS = next(ast.literal_eval(node.value) for node in tree.body
                          if isinstance(node, ast.Assign)
                          and getattr(node.targets[0], "id", "") == "FEATURE_GROUPS")
    assert set(fi.ENTITIES) == set(FEATURE_GROUPS) == {"customer", "product"}
    for entity, (table, id_column, id_type, columns) in fi.ENTITIES.items():
        key, key_type, stack_columns = FEATURE_GROUPS[entity]
        assert (id_column, id_type, tuple(columns)) == (key, key_type, tuple(stack_columns))
        assert table == f"{entity}_features_daily"
    assert fi.group_name("beta", "customer") == "edp-beta-customer-features"
    assert fi.group_name("beta", "product") == "edp-beta-product-features"


def test_types_follow_docs_features(tmp_path):
    cols = dict(fi.ENTITIES["customer"][3])
    assert cols == {"order_count_30d": "Integral", "avg_order_value_90d": "Fractional",
                    "return_rate_90d": "Fractional", "days_since_last_order": "Integral"}
    assert dict(fi.ENTITIES["product"][3]) == {"product_return_rate_90d": "Fractional"}
    assert fi.ENTITIES["customer"][2] == "String" and fi.ENTITIES["product"][2] == "Integral"


def test_a_record_has_the_id_the_strings_and_every_feature_that_is_not_null():
    row = {"customer_id": "C0007850", "event_time": "2026-10-07T03:59:59.999Z",
           "feature_date": "2026-10-06", "order_count_30d": 5.0, "avg_order_value_90d": 83.95,
           "return_rate_90d": None, "days_since_last_order": 0}
    record = {v["FeatureName"]: v["ValueAsString"] for v in fi.to_record("customer", row)}
    assert record == {"customer_id": "C0007850", "event_time": "2026-10-07T03:59:59.999Z",
                      "feature_date": "2026-10-06", "order_count_30d": "5",  # Integral: no ".0"
                      "avg_order_value_90d": "83.95", "days_since_last_order": "0"}
    assert "return_rate_90d" not in record  # a null is left out
    product = fi.to_record("product", {"product_id": 12, "event_time": "e", "feature_date": "d",
                                       "product_return_rate_90d": 0.25})
    assert {v["FeatureName"]: v["ValueAsString"] for v in product}["product_id"] == "12"


def test_the_range_starts_after_the_watermark():
    assert fi.plan_range(None, None, None, day(1), day(6)) == (day(1), day(6))  # first run
    assert fi.plan_range(None, None, day(4), day(1), day(6)) == (day(5), day(6))
    assert fi.plan_range(None, None, day(6), day(1), day(6)) is None  # nothing new
    assert fi.plan_range(day(2), day(3), day(6), day(1), day(6)) == (day(2), day(3))
    assert fi.plan_range(None, None, None, None, None) is None  # an empty table


def test_the_watermark_only_moves_forward_on_a_repair():
    assert fi.new_watermark(day(4), day(6), explicit_dates=False) == day(6)
    assert fi.new_watermark(None, day(6), explicit_dates=True) == day(6)
    assert fi.new_watermark(day(6), day(3), explicit_dates=True) == day(6)  # never back


def test_args():
    args = fi.parse_args(["--only_ids", "C1, C2", "--start_date", "2026-10-01", "--JOB_NAME", "x"])
    assert args.only_ids == ["C1", "C2"] and args.start_date == day(1) and args.stage == "beta"
    assert args.gold_bucket == "edp-beta-gold-496744632397"
    assert fi.parse_args([]).only_ids is None
    with pytest.raises(ValueError):
        fi.parse_args(["--start_date", "2026-10-03", "--end_date", "2026-10-02"])


class Throttled(Exception):
    response = {"Error": {"Code": "ThrottlingException"}}


class Denied(Exception):
    response = {"Error": {"Code": "AccessDeniedException"}}


def test_throttling_is_retried_with_a_growing_wait_and_other_errors_fail_with_the_record():
    waits, calls = [], []

    def flaky():
        calls.append(1)
        if len(calls) < 4:
            raise Throttled("slow down")
        return "ok"

    assert fi.send_with_retries(flaky, "put x", sleep=waits.append) == "ok"
    assert waits == [0.5, 1.0, 2.0]

    def denied():
        raise Denied("no")

    with pytest.raises(fi.IngestError, match="put x: AccessDeniedException"):
        fi.send_with_retries(denied, "put x", sleep=waits.append)

    def always():
        raise Throttled("still")

    with pytest.raises(fi.IngestError, match="ThrottlingException"):
        fi.send_with_retries(always, "put y", sleep=lambda s: None)


class FakeClient:
    def __init__(self):
        self.calls = []

    def put_record(self, **kw):
        self.calls.append(("put", kw["FeatureGroupName"], kw["Record"][0]["ValueAsString"],
                           kw["Record"][2]["ValueAsString"]))

    def delete_record(self, **kw):
        self.calls.append(("delete", kw["FeatureGroupName"], kw["RecordIdentifierValueAsString"],
                           kw["EventTime"], kw["DeletionMode"]))


def test_a_partition_sends_in_the_order_it_gets_and_deletes_are_soft_deletes():
    client = FakeClient()
    row = {"order_count_30d": 1, "avg_order_value_90d": 1.5, "return_rate_90d": None,
           "days_since_last_order": 0}
    rows = [
        {"id": "A", "action": "put", "feature_date": "2026-10-01", "event_time": "t1", **row},
        {"id": "A", "action": "delete", "feature_date": "2026-10-02",
         "event_time": "2026-10-03T03:59:59.999Z", **row},
        {"id": "A", "action": "put", "feature_date": "2026-10-03", "event_time": "t3", **row},
    ]
    ((puts, deletes),) = list(fi.send_partition(iter(rows), "customer", "g", lambda: client))
    assert (puts, deletes) == (2, 1)
    assert [c[0] for c in client.calls] == ["put", "delete", "put"]
    assert client.calls[1] == ("delete", "g", "A", "2026-10-03T03:59:59.999Z", "SoftDelete")


class FakeS3:
    class exceptions:  # noqa: N801
        class NoSuchKey(Exception):
            pass

    def __init__(self, body=None):
        self.body, self.put, self.events = body, None, []

    def get_object(self, Bucket, Key):  # noqa: N803
        if self.body is None:
            raise self.exceptions.NoSuchKey()
        return {"Body": type("B", (), {"read": lambda s: self.body})()}

    def put_object(self, **kw):
        self.put = kw
        self.events.append(("watermark", None))


def test_state_is_read_and_written_as_json_at_the_one_key():
    assert fi.read_state(FakeS3(), "b") == {}
    assert fi.read_state(FakeS3(b'{"customer": "2026-10-06"}'), "b") == {"customer": "2026-10-06"}
    s3 = FakeS3()
    fi.write_state(s3, "b", {"customer": "2026-10-06"})
    assert s3.put["Key"] == "featurestore/_state/ingest.json"
    assert json.loads(s3.put["Body"]) == {"customer": "2026-10-06"}


# ---------- the run: watermark rules, with the table step replaced ----------


class Session:
    """The local session, except that run() may not stop it."""

    def __init__(self, spark):
        self._spark = spark
        self.sparkContext = type("C", (), {"_gateway": type("G", (), {
            "shutdown_callback_server": staticmethod(lambda: None)})})

    def __getattr__(self, name):
        return getattr(self._spark, name)

    def stop(self):
        pass


@pytest.fixture
def run_env(monkeypatch):
    s3 = FakeS3()
    monkeypatch.setattr("boto3.client", lambda *a, **k: s3)
    monkeypatch.setattr(fi, "build_session", lambda bucket: Session(None))
    stopped = []
    monkeypatch.setattr(fi, "stop_spark", stopped.append)
    import feature_docs

    monkeypatch.setattr(feature_docs, "apply_feature_metadata",
                        lambda sm, groups, docs, log=print: s3.events.append(("docs", groups)))
    return s3, stopped


def test_a_default_run_writes_the_watermark_after_the_send(run_env, monkeypatch):
    s3, stopped = run_env
    monkeypatch.setattr(fi, "ingest_table", lambda spark, f, entity, a, st: day(6))
    fi.main(["--stage", "beta"])
    assert json.loads(s3.put["Body"]) == {"customer": "2026-10-06", "product": "2026-10-06"}
    assert len(stopped) == 1


def test_nothing_new_writes_nothing(run_env, monkeypatch, capsys):
    s3, _ = run_env
    monkeypatch.setattr(fi, "ingest_table", lambda *a: None)
    fi.main(["--stage", "beta"])
    assert s3.put is None and "nothing new" in capsys.readouterr().out


def test_a_probe_with_only_ids_never_moves_the_watermark(run_env, monkeypatch):
    s3, _ = run_env
    monkeypatch.setattr(fi, "ingest_table", lambda *a: day(6))
    fi.main(["--stage", "beta", "--only_ids", "C0007850", "--start_date", "2026-10-01",
             "--end_date", "2026-10-06"])
    assert s3.put is None


def test_a_failed_send_leaves_the_watermark_alone_and_stops_spark(run_env, monkeypatch, capsys):
    s3, stopped = run_env

    def fail(*a):
        raise fi.IngestError("put g C1 2026-10-02: AccessDeniedException: no")

    monkeypatch.setattr(fi, "ingest_table", fail)
    with pytest.raises(fi.IngestError):
        fi.main(["--stage", "beta"])
    assert s3.put is None and len(stopped) == 1
    out = capsys.readouterr().out
    assert "FAILED: IngestError: put g C1 2026-10-02: AccessDeniedException" in out


# ---------- Spark: the delete rule and the order ----------


@pytest.fixture(scope="module")
def spark():
    pyspark_sql = pytest.importorskip("pyspark.sql")
    old_tz = os.environ.get("TZ")
    os.environ["TZ"] = "UTC"
    time.tzset()
    session = None
    try:
        session = (pyspark_sql.SparkSession.builder.master("local[1]").appName("ingest-tests")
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


def customer_table(spark, rows):
    """rows: (customer_id, day number). event_time = end of that New York day (October: UTC-4)."""
    from datetime import datetime

    data = [(c, day(d), datetime(2026, 10, d + 1, 3, 59, 59, 999000), d, float(d), None, d)
            for c, d in rows]
    spark.createDataFrame(
        data, "customer_id string, feature_date date, event_time timestamp, "
              "order_count_30d int, avg_order_value_90d double, return_rate_90d double, "
              "days_since_last_order int").createOrReplaceGlobalTempView("customer_features_daily")


def test_an_id_with_a_row_on_the_day_before_and_none_on_the_day_gets_a_delete(spark):
    customer_table(spark, [("A", 1), ("A", 2), ("A", 3),  # always there: never deleted
                           ("B", 1), ("B", 2),  # gone on day 3
                           ("C", 1), ("C", 3)])  # gone on day 2, back on day 3
    df = fi.actions(spark, "global_temp", "customer", day(2), day(3), None)
    got = [(r["id"], r["action"], r["feature_date"], r["event_time"]) for r in
           df.orderBy("id", "feature_date").collect()]
    assert got == [
        ("A", "put", "2026-10-02", "2026-10-03T03:59:59.999Z"),
        ("A", "put", "2026-10-03", "2026-10-04T03:59:59.999Z"),
        ("B", "put", "2026-10-02", "2026-10-03T03:59:59.999Z"),
        ("B", "delete", "2026-10-03", "2026-10-04T03:59:59.999Z"),  # end of day 3
        ("C", "delete", "2026-10-02", "2026-10-03T03:59:59.999Z"),  # end of day 2
        ("C", "put", "2026-10-03", "2026-10-04T03:59:59.999Z"),
    ]
    # only the days after the range start: day 1 is not sent again, but day 1 decides day 2
    assert not [r for r in got if r[2] == "2026-10-01"]


def test_the_first_day_of_a_range_is_not_compared_with_a_day_that_does_not_exist(spark):
    customer_table(spark, [("A", 1), ("B", 1)])
    df = fi.actions(spark, "global_temp", "customer", day(1), day(1), None)
    assert {(r["id"], r["action"]) for r in df.collect()} == {("A", "put"), ("B", "put")}


def test_only_ids_limits_puts_and_deletes(spark):
    customer_table(spark, [("A", 1), ("B", 1), ("B", 2), ("A", 2), ("C", 1)])
    df = fi.actions(spark, "global_temp", "customer", day(1), day(2), ["C", "A"])
    assert {(r["id"], r["action"], r["feature_date"]) for r in df.collect()} == {
        ("A", "put", "2026-10-01"), ("A", "put", "2026-10-02"),
        ("C", "put", "2026-10-01"), ("C", "delete", "2026-10-02")}


def test_a_null_feature_stays_null_and_an_integral_stays_whole(spark):
    customer_table(spark, [("A", 2)])
    ((row,),) = [[r.asDict() for r in fi.actions(
        spark, "global_temp", "customer", day(2), day(2), None).collect()]]
    assert row["return_rate_90d"] is None and row["order_count_30d"] == 2
    record = {v["FeatureName"] for v in fi.to_record("customer", {**row, "customer_id": "A"})}
    assert "return_rate_90d" not in record and "order_count_30d" in record


def test_one_partition_holds_all_of_an_ids_rows_oldest_first(spark):
    customer_table(spark, [(c, d) for c in "ABCDEFGHIJ" for d in (3, 1, 2, 4)])
    df = fi.actions(spark, "global_temp", "customer", day(1), day(4), None)
    partitions = fi.order_for_sending(df).rdd.glom().map(
        lambda rows: [(r["id"], r["feature_date"]) for r in rows]).collect()
    seen = {}
    for number, rows in enumerate(partitions):
        assert rows == sorted(rows)  # sorted by id, then date, inside the partition
        for id_, _ in rows:
            assert seen.setdefault(id_, number) == number  # an id is in one partition only
    assert sorted(seen) == list("ABCDEFGHIJ")
    assert all(len([r for p in partitions for r in p if r[0] == i]) == 4 for i in seen)


def test_blank_and_null_ids_are_not_sent_and_are_counted(spark):
    from datetime import datetime

    data = [("A", day(2), datetime(2026, 10, 3, 3, 59, 59), 1, 1.0, None, 0),
            ("", day(2), datetime(2026, 10, 3, 3, 59, 59), 1, 1.0, None, 0),
            ("  ", day(2), datetime(2026, 10, 3, 3, 59, 59), 1, 1.0, None, 0),
            (None, day(2), datetime(2026, 10, 3, 3, 59, 59), 1, 1.0, None, 0)]
    spark.createDataFrame(
        data, "customer_id string, feature_date date, event_time timestamp, "
              "order_count_30d int, avg_order_value_90d double, return_rate_90d double, "
              "days_since_last_order int").createOrReplaceGlobalTempView("customer_features_daily")
    assert fi.blank_id_rows(spark, "global_temp.customer_features_daily", "customer_id",
                            day(2), day(2)) == 3
    df = fi.actions(spark, "global_temp", "customer", day(2), day(2), None)
    assert [r["id"] for r in df.collect()] == ["A"]  # no put for a blank id, no delete either


def test_the_feature_descriptions_follow_a_successful_run_even_when_nothing_is_new(
        run_env, monkeypatch):
    s3, _ = run_env
    monkeypatch.setattr(fi, "ingest_table", lambda spark, f, entity, a, st: day(6))
    fi.main(["--stage", "beta"])
    groups = {"customer": "edp-beta-customer-features", "product": "edp-beta-product-features"}
    assert s3.events == [("watermark", None), ("docs", groups)]  # after the watermark
    s3.events.clear()
    monkeypatch.setattr(fi, "ingest_table", lambda *a: None)
    fi.main(["--stage", "beta"])  # nothing new: the text is still applied
    assert s3.events == [("docs", groups)]


def test_no_descriptions_are_set_when_the_send_failed(run_env, monkeypatch):
    s3, _ = run_env

    def fail(*a):
        raise fi.IngestError("put failed")

    monkeypatch.setattr(fi, "ingest_table", fail)
    with pytest.raises(fi.IngestError):
        fi.main(["--stage", "beta"])
    assert s3.events == []
