"""Perf copy scripts (glue/perf_build.py, glue/perf_join.py): the plan without Spark, then a
small run on local Spark when pyspark is installed (CI fails if it is not)."""

from __future__ import annotations

import importlib.util
import os
import sys
from pathlib import Path

import pytest

GLUE = Path(__file__).resolve().parents[1] / "glue"


def load(name):
    spec = importlib.util.spec_from_file_location(f"{name}_under_test", GLUE / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def build():
    return load("perf_build")


@pytest.fixture(scope="module")
def join():
    return load("perf_join")


def test_args_and_defaults(build):
    args = build.parse_args(["--copies", "10", "--JOB_NAME", "x"])  # Glue's own args are ignored
    assert (args.copies, args.busy_share, args.stage) == (10, 0.2, "beta")
    assert args.silver_bucket == "edp-beta-silver-496744632397"
    with pytest.raises(ValueError):
        build.parse_args(["--copies", "0"])
    with pytest.raises(ValueError):
        build.parse_args(["--copies", "1", "--busy_share", "1"])
    with pytest.raises(SystemExit):  # beta only
        build.parse_args(["--copies", "1", "--stage", "prod"])


def test_ids_stay_unique_across_copies(build):
    # Silver ids are below the offset, so id + k * offset never meets another copy's id
    assert build.ID_OFFSET > 11_066 and build.ID_OFFSET > 26_378


def test_busy_condition_and_locations(build):
    assert build.busy_condition(0.2) == "pmod(hash(order_id), 100) < 20"
    assert build.table_location("b", "orders") == "s3://b/_perf/orders/"


def test_join_reads_the_perf_tables_and_silver_products(join):
    sql = join.join_sql("beta")
    assert "glue.edp_beta_perf.orders" in sql and "glue.edp_beta_perf.order_items" in sql
    assert "glue.edp_beta_silver.products" in sql
    assert "edp_beta_gold" not in sql


@pytest.fixture(scope="module")
def spark():
    if "pyspark" not in sys.modules and importlib.util.find_spec("pyspark") is None:
        if os.environ.get("CI"):
            pytest.fail("pyspark is not installed")
        pytest.skip("pyspark not installed")
    from pyspark.sql import SparkSession

    session = (SparkSession.builder.master("local[1]")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.ui.enabled", "false").getOrCreate())
    yield session
    session.stop()


def test_copies_have_new_ids_earlier_dates_and_a_busy_customer(build, spark):
    from datetime import datetime

    orders = spark.createDataFrame(
        [(i, f"C{i}", datetime(2026, 10, 5), datetime(2026, 10, 5), datetime(2026, 10, 5))
         for i in range(1, 51)],
        "order_id bigint, customer_id string, order_ts timestamp, updated_at timestamp, "
        "_change_ts timestamp",
    )
    orders.createOrReplaceTempView("orders")
    spark.catalog.setCurrentDatabase("default")

    class Session:  # build_orders reads spark.table(f"{silver}.orders"); serve the view
        table = staticmethod(lambda name: orders)
        range = staticmethod(spark.range)

    df = build.build_orders(Session, "silver", 4, 0.2)
    rows = df.collect()
    assert len(rows) == 200
    assert len({r.order_id for r in rows}) == 200
    assert "k" not in df.columns
    assert {r.order_ts.day for r in rows} == {5, 4, 3, 2}
    busy = sum(r.customer_id == build.BUSY_CUSTOMER for r in rows)
    assert 20 <= busy <= 60  # about 20% of 200


# ---------- P5 tuning: perf_join variants ----------
def test_join_variant_defaults_to_the_untouched_baseline(join):
    args = join.parse_args(["--stage", "beta", "--JOB_NAME", "x"])
    assert args.variant == "baseline"
    settings, query = join.VARIANTS["baseline"]
    assert settings == {} and query == "revenue"
    assert "GROUP BY date(o.order_ts), p.category" in join.join_sql("beta")  # same query as before


@pytest.mark.parametrize("variant", ["baseline", "aqe", "nobroadcast", "dpp_off", "dpp_on"])
def test_join_variants_are_accepted(join, variant):
    assert join.parse_args(["--variant", variant]).variant == variant


def test_join_rejects_an_unknown_variant(join):
    with pytest.raises(SystemExit):
        join.parse_args(["--variant", "turbo"])


def test_each_variant_changes_only_its_own_settings(join):
    v = join.VARIANTS
    assert set(v["aqe"][0]) == {
        "spark.sql.adaptive.coalescePartitions.parallelismFirst",
        "spark.sql.adaptive.advisoryPartitionSizeInBytes",
        "spark.sql.shuffle.partitions",
    }
    assert v["aqe"][0]["spark.sql.adaptive.coalescePartitions.parallelismFirst"] == "false"
    assert set(v["nobroadcast"][0].values()) == {"-1"}
    on, off = v["dpp_on"][0], v["dpp_off"][0]
    assert list(on) == list(off) == ["spark.sql.optimizer.dynamicPartitionPruning.enabled"]
    assert (on.popitem()[1], off.popitem()[1]) == ("true", "false")
    assert v["dpp_on"][1] == v["dpp_off"][1] == "last30"
    assert v["aqe"][1] == v["nobroadcast"][1] == "revenue"


def test_last_30_days_window_and_query(join):
    assert join.window("2026-10-06") == ("2026-09-07", "2026-10-06")  # 30 days, both included
    assert join.window("2026-03-01", 2) == ("2026-02-28", "2026-03-01")
    args = join.parse_args(["--variant", "dpp_on", "--window_end", "2026-10-01"])
    assert args.window_end == "2026-10-01"
    sql = join.last30_sql("beta", args.window_end)
    assert "BETWEEN date '2026-09-02' AND date '2026-10-01'" in sql
    assert "glue.edp_beta_perf.orders" in sql and "glue.edp_beta_perf.dim_date" in sql
    with pytest.raises(SystemExit):
        join.parse_args(["--window_end", "yesterday"])


def sql_dim(join):
    return join.dim_date_sql("2026-10-06")


def test_flag_variants_filter_the_date_table_on_the_flag_only(join):
    for variant, dpp in (("dpp_flag_off", "false"), ("dpp_flag_on", "true")):
        settings, query = join.VARIANTS[variant]
        assert settings == {"spark.sql.optimizer.dynamicPartitionPruning.enabled": dpp}
        assert query == "last30_flag"
        assert join.parse_args(["--variant", variant]).variant == variant
    sql = join.last30_sql("beta", "2026-10-06", flag=True)
    assert "WHERE d.window_flag = 1" in sql and "BETWEEN" not in sql  # no range to infer
    dim = sql_dim(join)
    assert "CAST(calendar_date BETWEEN" in dim and "AS int) AS window_flag" in dim  # not boolean
    assert "BETWEEN date '2026-09-07' AND date '2026-10-06'" in join.dim_date_sql("2026-10-06")
    assert "BETWEEN" in join.last30_sql("beta")  # the date-range variants are unchanged


# ---------- P5 skew variants ----------
SKEW_VARIANTS = ("skew_off", "skew_aqe", "skew_salt", "skew_broadcast")


def test_skew_variants_all_start_from_200_shuffle_partitions(join):
    for name in (*SKEW_VARIANTS, "skew_prep"):
        assert join.parse_args(["--variant", name]).variant == name
        assert join.VARIANTS[name][0]["spark.sql.shuffle.partitions"] == "200"


def test_only_skew_aqe_turns_aqe_skew_handling_on(join):
    key = "spark.sql.adaptive.skewJoin.enabled"
    on = [n for n in SKEW_VARIANTS if join.VARIANTS[n][0].get(key) == "true"]
    assert on == ["skew_aqe"]
    assert join.VARIANTS["skew_off"][1] == "skew_join" == join.VARIANTS["skew_aqe"][1]
    assert join.VARIANTS["skew_salt"][1] == "skew_salt"
    assert join.VARIANTS["skew_broadcast"][1] == "skew_broadcast"


def test_skew_sql_text(join):
    assert "/*+ BROADCAST(p) */" in join.skew_sql("beta", "skew_broadcast")
    assert "BROADCAST" not in join.skew_sql("beta", "skew_join")
    salt = join.skew_sql("beta", "skew_salt")
    assert "o.salt = p.salt" in salt and "sequence(0, 15)" in salt and "pmod(order_id, 16)" in salt
    assert "glue.edp_beta_perf.orders" in join.profile_sql("beta")  # built from the perf orders


def test_skew_queries_agree_on_local_spark(join, spark, tmp_path):
    """Plain, salted and broadcast joins give the same answer, and the busy customer is one key."""
    from datetime import datetime

    ts = datetime(2026, 10, 1)
    rows = [(i, f"C{i % 7}", ts, float(i), False, 1.0) for i in range(1, 400)]
    rows += [(1000 + i, join.HOT_KEY, ts, 2.0, False, 1.0) for i in range(300)]  # the busy one
    rows += [(5000, "C1", ts, 99.0, True, 1.0)]  # a test order: left out
    spark.sql("DROP DATABASE IF EXISTS skewtest CASCADE")
    spark.sql(f"CREATE DATABASE skewtest LOCATION '{tmp_path}'")  # not the repo's spark-warehouse
    spark.createDataFrame(
        rows, "order_id bigint, customer_id string, order_ts timestamp, total_amount double, "
              "is_test boolean, x double"
    ).write.mode("overwrite").saveAsTable("skewtest.orders")
    spark.sql(join.PROFILE_SQL.format(perf="skewtest")).write.mode("overwrite").saveAsTable(
        "skewtest.customer_profile")
    profile = spark.table("skewtest.customer_profile")
    assert profile.where(f"customer_key = '{join.HOT_KEY}'").count() == 1  # one hot key
    assert profile.where("segment = 'hot'").count() == 1

    def run(query):
        sql = join.SKEW_SQL[query].format(perf="skewtest")
        return sorted(tuple(r) for r in spark.sql(sql).collect())

    plain = run("skew_join")
    assert run("skew_salt") == plain
    assert run("skew_broadcast") == plain
    assert sum(r[1] for r in plain) == 399 + 300  # every non-test order found its profile
    assert dict((r[0], r[1]) for r in plain)["hot"] == 300
    spark.sql("DROP DATABASE skewtest CASCADE")
