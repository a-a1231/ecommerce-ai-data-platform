"""Daily features (glue/feature_build.py, docs/features.md): the as-of rules on a small local Spark.

Every test builds a tiny Silver in temp views and runs the same functions the job runs. Times are
UTC; October is daylight time in New York, so the business day Oct N ends at Oct N+1 03:59:59.999
UTC. Iceberg and AWS are not touched: the write step is replaced by a recorder (and its range
condition is checked as text). In CI a skipped Spark test fails (tests/conftest.py).
"""

from __future__ import annotations

import importlib.util
import os
import re
import sys
import time
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def load(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


fb = load(ROOT / "glue" / "feature_build.py", "feature_build_under_test")

SCHEMAS = {
    "orders": "order_id bigint, customer_id string, order_ts timestamp, "
              "total_amount decimal(12,2), discount_amount decimal(12,2), is_test boolean, "
              "status string, updated_at timestamp",
    "order_status": "order_id bigint, status string, cancelled_at timestamp, updated_at timestamp",
    "payments": "payment_id bigint, order_id bigint, amount decimal(12,2), payment_status string, "
                "payment_ts timestamp, refund_amount decimal(12,2), updated_at timestamp",
    "order_items": "order_item_id bigint, order_id bigint, product_id bigint, quantity int",
    "returns_refunds": "return_id bigint, order_id bigint, order_item_id bigint, "
                       "return_ts timestamp, refund_ts timestamp, refund_amount decimal(12,2)",
}


def t(day, hour=12, month=10):
    return datetime(2026, month, day, hour, 0, 0)


@pytest.fixture(scope="module")
def spark():
    pyspark_sql = pytest.importorskip("pyspark.sql")
    old_tz = os.environ.get("TZ")
    os.environ["TZ"] = "UTC"  # collect() gives naive local datetimes: make that UTC
    time.tzset()
    session = None
    try:
        session = (pyspark_sql.SparkSession.builder.master("local[1]").appName("feature-tests")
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


class Silver:
    """Rows of the five Silver tables. order() adds an order with a captured payment and lines."""

    def __init__(self):
        self.rows = {name: [] for name in SCHEMAS}
        self.item_ids = iter(range(1, 1000))

    def order(self, oid, customer, placed, *, lines=((10, 1),), total=100, discount=0,
              paid_at="same", pay_status="captured", is_test=False, status="open"):
        self.rows["orders"].append((oid, customer, placed, Decimal(total), Decimal(discount),
                                    is_test, status, placed))
        if paid_at is not None:
            when = placed if paid_at == "same" else paid_at
            self.rows["payments"].append((oid * 10, oid, Decimal(total - discount), pay_status,
                                          when, None, when))
        for product, qty in lines:
            self.rows["order_items"].append((next(self.item_ids), oid, product, qty))
        return self

    def cancel(self, oid, at):
        self.rows["order_status"].append((oid, "cancelled", at, at))
        return self

    def refund(self, oid, amount, at, *, payment_updated=None):
        """A refund on the payment, with its own dated returns_refunds row when `at` is given."""
        pay = next(p for p in self.rows["payments"] if p[1] == oid)
        i = self.rows["payments"].index(pay)
        self.rows["payments"][i] = (*pay[:5], Decimal(amount), payment_updated or at)
        return self

    def returned(self, oid, item_index, at, *, refund_at=None, amount=None):
        item = [i for i in self.rows["order_items"] if i[1] == oid][item_index]
        self.rows["returns_refunds"].append(
            (len(self.rows["returns_refunds"]) + 1, oid, item[0], at, refund_at,
             None if amount is None else Decimal(amount)))
        return self

    def register(self, spark):
        for name, schema in SCHEMAS.items():
            spark.createDataFrame(self.rows[name], schema).createOrReplaceTempView(f"src_{name}")

    def build(self, spark, start, end):
        self.register(spark)
        fb.prepare(spark)
        customers, products = fb.build_features(spark, start, end)
        return rows(customers, "customer_id"), rows(products, "product_id")


def rows(df, key):
    return {(r[key], r["feature_date"]): r.asDict() for r in df.collect()}


D = date  # D(2026, 10, 1)


def day(n):
    return D(2026, 10, n)


# ---------- event_time and the day ----------


def test_event_time_is_the_end_of_the_new_york_day(spark):
    s = Silver().order(1, "c1", t(1))
    customers, _ = s.build(spark, day(1), day(2))
    assert customers[("c1", day(1))]["event_time"] == datetime(2026, 10, 2, 3, 59, 59, 999000)
    assert customers[("c1", day(2))]["event_time"] == datetime(2026, 10, 3, 3, 59, 59, 999000)


def test_a_payment_after_the_end_of_the_day_counts_from_the_next_day(spark):
    # placed Oct 1 11:00 ET, captured Oct 2 00:30 ET (04:30 UTC): not counted on Oct 1
    s = Silver().order(1, "c1", t(1, 15), paid_at=datetime(2026, 10, 2, 4, 30))
    customers, _ = s.build(spark, day(1), day(2))
    assert ("c1", day(1)) not in customers
    assert customers[("c1", day(2))]["order_count_30d"] == 1


def test_business_days_are_every_calendar_day_including_weekends(spark):
    s = Silver().order(1, "c1", t(1))  # Oct 3-4 2026 are Saturday and Sunday
    customers, _ = s.build(spark, day(1), day(6))
    assert [d for (_, d) in sorted(customers)] == [day(n) for n in range(1, 7)]
    assert [customers[("c1", day(n))]["days_since_last_order"] for n in range(1, 7)] == [
        0, 1, 2, 3, 4, 5]


# ---------- as-of: later events never change a day ----------


def test_a_cancellation_after_D_does_not_change_D(spark):
    s = (Silver().order(1, "c1", t(1)).order(2, "c1", t(1, 14), total=50)
         .cancel(2, t(3, 10)))  # order 2 cancelled on Oct 3 (06:00 ET)
    customers, _ = s.build(spark, day(1), day(4))
    counts = [customers[("c1", day(n))]["order_count_30d"] for n in range(1, 5)]
    assert counts == [2, 2, 1, 1]  # Oct 1 and Oct 2 keep it; the cancellation shows from Oct 3
    assert customers[("c1", day(1))]["avg_order_value_90d"] == 75.0
    assert customers[("c1", day(3))]["avg_order_value_90d"] == 100.0
    # and building Oct 1 alone, with the cancellation already in Silver, gives the same row
    alone, _ = s.build(spark, day(1), day(1))
    assert alone[("c1", day(1))] == customers[("c1", day(1))]


def test_an_orders_status_cancellation_is_dated_by_updated_at(spark):
    s = Silver().order(1, "c1", t(1)).order(2, "c1", t(1, 14), status="cancelled")
    s.rows["orders"][-1] = (*s.rows["orders"][-1][:7], t(2, 10))  # updated_at, no order_status row
    customers, _ = s.build(spark, day(1), day(3))
    assert [customers[("c1", day(n))]["order_count_30d"] for n in (1, 2, 3)] == [2, 1, 1]


def test_a_return_after_D_is_not_counted(spark):
    s = (Silver().order(1, "c1", t(1), lines=((10, 5),)).returned(1, 0, t(3, 10)))
    customers, products = s.build(spark, day(1), day(4))
    assert [customers[("c1", day(n))]["return_rate_90d"] for n in range(1, 5)] == [
        0.0, 0.0, 1.0, 1.0]
    assert [products[(10, day(n))]["product_return_rate_90d"] for n in range(1, 5)] == [
        0.0, 0.0, 1.0, 1.0]


def test_a_return_counts_the_whole_line_and_once(spark):
    s = (Silver().order(1, "c1", t(1), lines=((10, 4), (11, 4)))
         .returned(1, 0, t(1, 13)).returned(1, 0, t(1, 14)))  # two returns of the same line
    customers, _ = s.build(spark, day(1), day(1))
    assert customers[("c1", day(1))]["return_rate_90d"] == 0.5  # 4 of 8 units


def test_a_refund_changes_the_value_only_from_the_day_it_is_known(spark):
    # 100 paid, 40 refunded through a dated return refund on Oct 3
    s = (Silver().order(1, "c1", t(1)).returned(1, 0, t(2, 10), refund_at=t(3, 10), amount=40)
         .refund(1, 40, t(3, 10)))
    customers, _ = s.build(spark, day(1), day(4))
    assert [customers[("c1", day(n))]["avg_order_value_90d"] for n in range(1, 5)] == [
        100.0, 100.0, 60.0, 60.0]


def test_a_full_refund_is_dated_by_the_payments_last_change(spark):
    s = Silver().order(1, "c1", t(1)).order(2, "c1", t(1, 14)).refund(2, 100, t(2, 10))
    customers, _ = s.build(spark, day(1), day(2))
    assert customers[("c1", day(1))]["avg_order_value_90d"] == 100.0
    assert customers[("c1", day(2))]["avg_order_value_90d"] == 50.0  # (100 + 0) / 2


# ---------- which orders count ----------


def test_only_counted_orders_make_rows(spark):
    s = (Silver().order(1, "test", t(1), is_test=True)
         .order(2, "failed", t(1), pay_status="failed")
         .order(3, "unpaid", t(1), paid_at=None)
         .order(4, "cancelled", t(1)).cancel(4, t(1, 13))
         .order(5, "ok", t(1)))
    customers, products = s.build(spark, day(1), day(2))
    assert {c for c, _ in customers} == {"ok"}
    assert {p for p, _ in products} == {10}


def test_a_refunded_payment_still_counts_as_captured(spark):
    s = Silver().order(1, "c1", t(1), pay_status="refunded").refund(1, 100, t(1, 13))
    customers, _ = s.build(spark, day(1), day(1))
    assert customers[("c1", day(1))]["order_count_30d"] == 1


# ---------- zero, null and the floor ----------


def test_no_history_in_the_window_gives_zero_and_nulls(spark):
    # the only order is 122 days before the feature day: a row exists, the windows are empty
    s = Silver().order(1, "c1", t(1, month=6))
    customers, _ = s.build(spark, day(1), day(1))
    row = customers[("c1", day(1))]
    assert row["order_count_30d"] == 0
    assert row["avg_order_value_90d"] is None and row["return_rate_90d"] is None
    assert row["days_since_last_order"] == 122


def test_the_windows_are_30_and_90_calendar_days_including_the_feature_day(spark):
    s = (Silver().order(1, "c1", datetime(2026, 9, 2, 16, 0))  # Sep 2: day D-29 for Oct 1
         .order(2, "c1", datetime(2026, 9, 1, 16, 0), total=10))  # Sep 1: day D-30
    customers, _ = s.build(spark, day(1), day(1))
    row = customers[("c1", day(1))]
    assert row["order_count_30d"] == 1  # Sep 2 in, Sep 1 out
    assert row["avg_order_value_90d"] == 55.0  # both inside 90 days


def test_the_product_floor_is_five_units(spark):
    s = (Silver().order(1, "c1", t(1), lines=((10, 4), (11, 5), (12, 5)))
         .returned(1, 0, t(1, 13)).returned(1, 1, t(1, 13)))
    _, products = s.build(spark, day(1), day(1))
    assert products[(10, day(1))]["product_return_rate_90d"] is None  # 4 units sold
    assert products[(11, day(1))]["product_return_rate_90d"] == 1.0  # 5 sold, 5 returned
    assert products[(12, day(1))]["product_return_rate_90d"] == 0.0


def test_the_floor_counts_units_over_the_window_and_all_orders(spark):
    s = (Silver().order(1, "a", t(1), lines=((10, 3),)).order(2, "b", t(1, 14), lines=((10, 2),))
         .returned(2, 0, t(1, 15)))
    _, products = s.build(spark, day(1), day(1))
    assert products[(10, day(1))]["product_return_rate_90d"] == pytest.approx(0.4)  # 2 of 5


# ---------- rerun and range ----------


def test_rerunning_a_day_gives_identical_rows(spark):
    s = (Silver().order(1, "c1", t(1), lines=((10, 5),)).order(2, "c2", t(2), lines=((10, 2),))
         .returned(1, 0, t(2, 18)).cancel(2, t(3, 9)))
    first = s.build(spark, day(1), day(4))
    again = s.build(spark, day(1), day(4))
    assert first == again
    middle = s.build(spark, day(2), day(3))  # a rerun of two middle days gives the same two days
    assert {k: v for k, v in first[0].items() if day(2) <= k[1] <= day(3)} == middle[0]
    assert {k: v for k, v in first[1].items() if day(2) <= k[1] <= day(3)} == middle[1]


def test_only_the_days_of_the_range_are_built_and_overwritten():
    assert fb.overwrite_condition(day(2), day(3)) == (
        "feature_date >= DATE '2026-10-02' AND feature_date <= DATE '2026-10-03'")


def test_the_job_writes_only_the_range_and_nothing_when_a_check_fails(spark, monkeypatch):
    s = Silver().order(1, "c1", t(1)).order(2, "c2", t(2))
    s.register(spark)
    written = {}

    class Session:  # the local session, except that main() may not stop it or reach Iceberg
        def __getattr__(self, name):
            return getattr(spark, name)

        def stop(self):
            pass

        def table(self, name):  # the written tables are the ones named db.table
            return written[name.rsplit(".", 1)[1]] if "." in name else spark.table(name)

        sparkContext = type("C", (), {"_gateway": type("G", (), {
            "shutdown_callback_server": staticmethod(lambda: None)})})

    def record(spark_, features, table, df, location, start, end):
        written[table] = df
        written.setdefault("ranges", []).append((table, start, end))

    monkeypatch.setattr(fb, "build_session", lambda bucket: Session())
    monkeypatch.setattr(fb, "register_sources", lambda *a: None)
    monkeypatch.setattr(fb, "read_state", lambda *a: {})
    monkeypatch.setattr(fb, "write", record)

    ours = None

    def theirs(spark_, stage):
        nonlocal ours
        return ours

    monkeypatch.setattr(fb, "live_order_revenue", theirs)
    fb.prepare(spark)
    ours = fb.reconciliation_frame(spark, day(2), "to_timestamp('2026-10-03 03:59:59')")
    fb.main(["--stage", "beta", "--start_date", "2026-10-02", "--end_date", "2026-10-02"])
    assert written["ranges"] == [(fb.CUSTOMER_TABLE, day(2), day(2)),
                                 (fb.PRODUCT_TABLE, day(2), day(2))]
    assert {r.feature_date for r in written[fb.CUSTOMER_TABLE].collect()} == {day(2)}

    written.clear()  # a critical failure (dbt counts one order more): nothing is written
    ours = ours.limit(1)
    with pytest.raises(fb.FeatureCheckError, match="reconciliation"):
        fb.main(["--stage", "beta", "--start_date", "2026-10-02", "--end_date", "2026-10-02"])
    assert "ranges" not in written


def test_no_new_day_succeeds_without_writing(spark, monkeypatch, capsys):
    s = Silver().order(1, "c1", t(1))
    s.register(spark)
    monkeypatch.setattr(fb, "build_session", lambda bucket: spark)
    monkeypatch.setattr(fb, "register_sources", lambda *a: None)
    monkeypatch.setattr(fb, "read_state", lambda *a: {t_: day(1) for t_ in fb.TABLES})
    monkeypatch.setattr(fb, "write", lambda *a: pytest.fail("wrote"))
    stopped = []
    monkeypatch.setattr(fb, "stop_spark", stopped.append)
    fb.main(["--stage", "beta"])
    assert "no new day" in capsys.readouterr().out
    assert stopped == [spark]  # the session is stopped on this path too


def test_plan_range():
    first, latest = day(1), day(6)
    assert fb.plan_range(None, None, None, first, latest) == (day(1), day(6))  # first run
    assert fb.plan_range(None, None, day(4), first, latest) == (day(5), day(6))
    assert fb.plan_range(None, None, day(6), first, latest) is None  # nothing new
    assert fb.plan_range(day(2), day(3), day(6), first, latest) == (day(2), day(3))  # explicit
    assert fb.plan_range(None, None, None, None, None) is None  # no orders at all


def test_args():
    args = fb.parse_args(["--start_date", "2026-10-02", "--JOB_NAME", "x"])
    assert (args.stage, args.start_date, args.end_date) == ("beta", day(2), None)
    assert args.gold_bucket == "edp-beta-gold-496744632397"
    with pytest.raises(ValueError):
        fb.parse_args(["--start_date", "2026-10-03", "--end_date", "2026-10-02"])


# ---------- checks ----------


def test_band_compares_only_the_first_day_with_the_last_day_written_before():
    before = (day(1), 100)
    assert fb.band_failures({day(2): 120, day(3): 120}, before) == []
    assert len(fb.band_failures({day(2): 79}, before)) == 1  # under 80 %
    assert len(fb.band_failures({day(2): 151}, before)) == 1  # over 150 %
    assert fb.band_failures({day(2): 150, day(3): 80}, before) == []  # edges are inside
    assert fb.band_failures({day(2): 5}, (day(1), 10)) == []  # too few rows to judge
    assert fb.band_failures({day(2): 5}, None) == []  # a first backfill: nothing to compare with
    assert fb.band_failures({}, before) == []


def test_days_inside_one_run_are_not_compared_with_each_other():
    # the beta backfill: customers 1,713 -> 3,010 -> 3,994 -> ... (x1.76 on day 2) must pass
    counts = {day(1): 1713, day(2): 3010, day(3): 3994, day(4): 4803, day(5): 5165, day(6): 5739}
    assert fb.band_failures(counts, None) == []
    # the daily run: only the first (only) day is compared with yesterday's rows
    assert fb.band_failures({day(7): 5800}, (day(6), 5739)) == []
    assert "5739 on 2026-10-06" in fb.band_failures({day(7): 12000}, (day(6), 5739))[0]


def test_the_previous_day_is_the_last_day_written_before_the_start(spark):
    spark.createDataFrame(
        [(1, day(1)), (2, day(1)), (3, day(3)), (4, day(3)), (5, day(3)), (6, day(5))],
        "customer_id bigint, feature_date date").createOrReplaceGlobalTempView(fb.CUSTOMER_TABLE)
    last = fb.last_written_before
    assert last(spark, "global_temp", fb.CUSTOMER_TABLE, day(5)) == (day(3), 3)  # a gap is fine
    assert last(spark, "global_temp", fb.CUSTOMER_TABLE, day(4)) == (day(3), 3)
    assert last(spark, "global_temp", fb.CUSTOMER_TABLE, day(2)) == (day(1), 2)
    assert last(spark, "global_temp", fb.CUSTOMER_TABLE, day(1)) is None  # nothing before


def test_reconcile_exact(spark):
    ours = spark.createDataFrame([(1, Decimal("10.00")), (2, Decimal("5.00"))],
                                 "order_id bigint, net_revenue decimal(12,2)")
    same = ours
    assert fb.reconcile(spark, ours, same) == []
    fewer = ours.where("order_id = 1")
    assert "1 only here" in fb.reconcile(spark, ours, fewer)[0]
    other_value = spark.createDataFrame([(1, Decimal("10.00")), (2, Decimal("5.01"))],
                                        "order_id bigint, net_revenue decimal(12,2)")
    assert "net revenue differs on 1" in fb.reconcile(spark, ours, other_value)[0]


def test_the_job_reconciles_with_order_revenues_rules_at_the_cutoff(spark):
    """Orders and values of the job equal what order_revenue.sql would give: written here again
    in plain Python from the same Silver rows."""
    s = (Silver().order(1, "c1", t(1)).order(2, "c2", t(1), total=80, discount=10)
         .refund(2, 35, t(2, 10)).order(3, "c3", t(2), is_test=True)
         .order(4, "c4", t(2)).cancel(4, t(2, 15)).order(5, "c5", t(2), pay_status="failed"))
    s.register(spark)
    fb.prepare(spark)
    got = fb.reconciliation_frame(spark, day(2), "to_timestamp('2026-10-30 00:00:00')")
    values = {r.order_id: r.net_revenue for r in got.collect()}
    # order 2: (80 - 10) - 35 * 70 / 70 = 35.00 ; order 1: 100
    assert values == {1: Decimal("100.00"), 2: Decimal("35.00")}


@pytest.fixture(scope="module")
def deequ(spark):
    pytest.importorskip("pydeequ")
    yield spark
    spark.sparkContext._gateway.shutdown_callback_server()


def test_deequ_rules_pass_on_good_rows_and_name_every_failure(deequ):
    keys = ("customer_id", "feature_date", "event_time")
    cols = [c for c in fb.CUSTOMER_COLUMNS if c not in keys]
    rules = fb.deequ_rules("customer_id", cols)
    schema = ("customer_id string, feature_date date, event_time timestamp, order_count_30d int, "
              "avg_order_value_90d double, return_rate_90d double, days_since_last_order int")
    ts = datetime(2026, 10, 2, 3, 59)
    good = deequ.createDataFrame(
        [("a", day(1), ts, 1, 10.0, 0.5, 0), ("b", day(1), ts, 0, None, None, 3)], schema)
    assert all(ok for _, ok, _ in fb.run_deequ(good, rules))
    bad = deequ.createDataFrame(
        [("a", day(1), ts, -1, -5.0, 1.5, -1), ("a", day(1), ts, 1, 1.0, 0.5, 0)], schema)
    failed = {name for name, ok, _ in fb.run_deequ(bad, rules) if not ok}
    assert failed == {"unique (customer_id, feature_date)", "order_count_30d >= 0",
                      "avg_order_value_90d >= 0", "return_rate_90d in [0, 1] or null",
                      "days_since_last_order >= 0"}


def test_view_colour_agrees_with_the_dbt_helper():
    dbt = load(ROOT / "dbt" / "gold_colour.py", "gold_colour_for_feature_test")
    text = 'select * from "edp_beta_gold_green"."order_revenue"'
    assert fb.view_colour(text, "edp_beta_gold") == dbt.live_colour_from_view(text, "edp_beta_gold")
    assert fb.view_colour("", "edp_beta_gold") is None


def test_the_session_raises_the_http_pool_like_the_other_iceberg_jobs():
    import inspect

    src = inspect.getsource(fb.build_session)
    assert '"spark.sql.catalog.glue.http-client.apache.max-connections", "500"' in src
    for other in ("iceberg_maintenance.py", "perf_build.py"):
        assert "http-client.apache.max-connections" in (ROOT / "glue" / other).read_text()


def test_main_arms_the_hang_dump_and_always_cancels_it(spark, monkeypatch, capsys):
    calls = []
    monkeypatch.setattr(fb.faulthandler, "dump_traceback_later",
                        lambda secs, repeat, file: calls.append(("arm", secs, repeat)))
    monkeypatch.setattr(fb.faulthandler, "cancel_dump_traceback_later",
                        lambda: calls.append(("cancel",)))
    monkeypatch.setattr(fb, "build_session", lambda bucket: spark)
    monkeypatch.setattr(fb, "register_sources", lambda *a: None)
    monkeypatch.setattr(fb, "read_state", lambda *a: {t_: day(1) for t_ in fb.TABLES})
    monkeypatch.setattr(fb, "stop_spark", lambda session: calls.append(("stop",)))
    Silver().order(1, "c1", t(1)).register(spark)
    fb.main(["--stage", "beta"])
    assert calls[0] == ("arm", 300, True) and ("stop",) in calls
    assert calls[-1] == ("cancel",)
    assert "no new day" in capsys.readouterr().out
    calls.clear()  # a failure inside the run cancels it too
    monkeypatch.setattr(fb, "register_sources", lambda *a: 1 / 0)
    with pytest.raises(ZeroDivisionError):
        fb.main(["--stage", "beta"])
    assert ("stop",) in calls and calls[-1] == ("cancel",)  # stopped, and the dump cancelled


def test_log_lines_carry_a_time(capsys):
    fb.log("checks")
    out = capsys.readouterr().out
    assert re.fullmatch(r"\[\d\d:\d\d:\d\d\] checks\n", out)


def test_a_failed_check_is_logged_then_the_callback_server_and_spark_are_stopped(
        spark, monkeypatch, capsys):
    """The failure that hung the beta job: every message is logged first, then py4j's callback
    server is shut down and Spark stopped, then the error is raised."""
    order = []

    class Gateway:
        def shutdown_callback_server(self):
            order.append("callback server")

    class Session:
        sparkContext = type("C", (), {"_gateway": Gateway()})()

        def stop(self):
            order.append("spark stop")

    monkeypatch.setattr(fb, "build_session", lambda bucket: Session())
    monkeypatch.setattr(fb, "build", lambda *a: (_ for _ in ()).throw(
        fb.FeatureCheckError("customer_features_daily: unique (customer_id, feature_date): dup")))
    with pytest.raises(fb.FeatureCheckError, match="unique"):
        fb.main(["--stage", "beta"])
    out = capsys.readouterr().out
    assert "FAILED: FeatureCheckError: customer_features_daily: unique" in out
    assert order == ["callback server", "spark stop"]


def test_every_check_failure_is_logged_before_the_job_raises(deequ, capsys):
    spark = deequ
    s = Silver().order(1, "c1", t(1)).order(2, "c2", t(1))
    s.register(spark)
    fb.prepare(spark)
    customers, products = fb.build_features(spark, day(1), day(1))
    # 2 rows against 1,000 the day before: the band fails
    previous = {fb.CUSTOMER_TABLE: (date(2026, 9, 30), 1000), fb.PRODUCT_TABLE: None}
    theirs = spark.createDataFrame([(1, Decimal("100.00"))],
                                   "order_id bigint, net_revenue decimal(12,2)")
    with pytest.raises(fb.FeatureCheckError) as err:
        fb.check_all(spark, customers, products, previous, theirs, day(1))
    out = capsys.readouterr().out
    # the band, and the reconciliation (order 2 is not in theirs)
    assert out.count("CHECK FAILED:") == 2
    assert "customer_features_daily: 2026-10-01: 2 rows after 1000 on 2026-09-30" in out
    assert "reconciliation with order_revenue" in out and "reconciliation" in str(err.value)


def test_orders_with_no_customer_count_but_give_no_customer_feature_row(spark, capsys):
    s = (Silver().order(1, "", t(1)).order(2, "  ", t(1)).order(3, None, t(1))
         .order(4, "ok", t(1)))
    customers, products = s.build(spark, day(1), day(1))
    assert {c for c, _ in customers} == {"ok"}  # no blank or null customer row
    assert {p for p, _ in products} == {10}  # the product rows still see all four orders
    # the order set the reconciliation compares is untouched: all four are counted orders
    counted = {r["order_id"] for r in spark.table("f_counted").collect()}
    assert counted == {1, 2, 3, 4}
    assert "skipping orders with no customer id (3 orders on 1 day(s)" in capsys.readouterr().out


def test_the_blank_customer_rule_fails_a_blank_id_and_passes_real_ids(deequ):
    keys = ("customer_id", "feature_date", "event_time")
    cols = [c for c in fb.CUSTOMER_COLUMNS if c not in keys]
    rules = fb.deequ_rules("customer_id", cols)
    assert "customer_id not blank" in {n for n, _ in rules}
    assert "customer_id not blank" not in {n for n, _ in fb.deequ_rules("product_id", [])}
    schema = ("customer_id string, feature_date date, event_time timestamp, order_count_30d int, "
              "avg_order_value_90d double, return_rate_90d double, days_since_last_order int")
    ts = datetime(2026, 10, 2, 3, 59)
    bad = deequ.createDataFrame(
        [("a", day(1), ts, 1, 1.0, 0.5, 0), (" ", day(1), ts, 1, 1.0, 0.5, 0)], schema)
    assert {n for n, ok, _ in fb.run_deequ(bad, rules) if not ok} == {"customer_id not blank"}
