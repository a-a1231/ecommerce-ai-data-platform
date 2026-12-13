"""Perf join: daily revenue by category from orders x order_items x products on edp_<stage>_perf.

    --stage beta [--variant baseline|aqe|nobroadcast|dpp_off|dpp_on]

The shape of the Gold aggregate agg_daily_sales_by_category, as plain Spark SQL, run on the perf
copy. The default variant is the untuned baseline of docs/numbers/p5-baseline.md: no hints, no
config changes. The result replaces edp_<stage>_perf.daily_revenue_by_category, so the run
includes a write. The other variants (docs/numbers/p5-tuning.md) change one thing each:

  aqe          the same query; smaller, more shuffle partitions (the baseline's stage 5 ran as 4
               tasks and spilled 16 GB)
  nobroadcast  the same query with broadcast joins off (what broadcast buys)
  dpp_off/on   orders of the last 30 days through a small date table, dynamic partition pruning
               off / on; the result replaces edp_<stage>_perf.daily_orders_last30. Spark infers
               the date range from the filter on the date table and applies it to orders
               statically, so DPP has nothing left to do (see docs/numbers/p5-tuning.md)
  dpp_flag_off/on  the same, but the date table is filtered on a flag column (window_flag), which
               Spark cannot turn into a range on orders: the classic DPP case

  skew_prep    builds edp_<stage>_perf.customer_profile (one row per customer key, 4.1M rows)
  skew_off / skew_aqe / skew_salt / skew_broadcast
               orders (20M, 20% of them one customer, C9999999) joined to customer_profile on the
               customer key, both sides shuffled, so the busy customer lands in one task:
               AQE skew handling off / on, the hot key salted by hand, the profile broadcast.
               All four start from 200 shuffle partitions (Glue's 4 would hide the skew); the
               result replaces edp_<stage>_perf.orders_by_segment

Every run prints the plan (df.explain) to the job log.
Nothing at import time touches Spark, AWS or Glue.
"""

import argparse
import sys
from datetime import date, timedelta

ACCOUNT = "496744632397"

JOIN_SQL = """
SELECT date(o.order_ts) AS order_date,
       p.category,
       count(DISTINCT o.order_id) AS orders,
       sum(i.quantity) AS units,
       CAST(sum(i.quantity * i.unit_price - i.item_disc_amt) AS decimal(18, 2)) AS revenue_amount
FROM {perf}.orders AS o
JOIN {perf}.order_items AS i ON i.order_id = o.order_id
JOIN {silver}.products AS p ON p.product_id = i.product_id
WHERE NOT o.is_test
GROUP BY date(o.order_ts), p.category
"""


LAST30_SQL = """
SELECT d.calendar_date AS order_date,
       count(*) AS orders,
       CAST(sum(o.total_amount) AS decimal(18, 2)) AS revenue_amount
FROM {perf}.orders AS o
JOIN {perf}.dim_date AS d ON date(o.order_ts) = d.calendar_date
WHERE d.calendar_date BETWEEN date '{start}' AND date '{end}'
  AND NOT o.is_test
GROUP BY d.calendar_date
"""
# The filter is on the flag only: no date range for Spark to copy onto orders. The flag is an int
# compared with =: Spark skips dynamic pruning for a bare boolean filter (it does not count it as
# selective), which the first flag-on run showed (docs/numbers/p5-tuning.md).
LAST30_FLAG_SQL = """
SELECT d.calendar_date AS order_date,
       count(*) AS orders,
       CAST(sum(o.total_amount) AS decimal(18, 2)) AS revenue_amount
FROM {perf}.orders AS o
JOIN {perf}.dim_date AS d ON date(o.order_ts) = d.calendar_date
WHERE d.window_flag = 1
  AND NOT o.is_test
GROUP BY d.calendar_date
"""
DIM_DATE_SQL = """
SELECT calendar_date,
       CAST(calendar_date BETWEEN date '{start}' AND date '{end}' AS int) AS window_flag
FROM (SELECT explode(sequence(date '2021-01-01', date '2026-12-31', interval 1 day))
             AS calendar_date)
"""

HOT_KEY = "C9999999"  # the busy customer of perf_build.py
SALT_BUCKETS = 16
KEY_SPREAD = 700  # customer keys per Silver customer: one per copy number modulo this
# The customer key: the busy customer keeps its id; every other customer id is split by copy number
# (order_id = id + copy * 100000), which gives about 4.1M distinct keys of about 5 orders each.
KEY_EXPR = (
    f"CASE WHEN customer_id = '{HOT_KEY}' THEN customer_id "
    f"ELSE concat(customer_id, '-', pmod(order_id DIV 100000, {KEY_SPREAD})) END"
)
PROFILE_SQL = f"""
SELECT customer_key,
       CASE WHEN customer_key = '{HOT_KEY}' THEN 'hot'
            ELSE element_at(array('retail', 'vip', 'business', 'new'),
                            pmod(hash(customer_key), 4) + 1) END AS segment,
       element_at(array('us-east', 'us-west', 'eu', 'apac'),
                  pmod(hash(customer_key, 7), 4) + 1) AS region
FROM (SELECT DISTINCT {KEY_EXPR} AS customer_key FROM {{perf}}.orders)
"""
SKEW_ORDERS = f"""
SELECT total_amount, order_id, {KEY_EXPR} AS customer_key
FROM {{perf}}.orders WHERE NOT is_test
"""
SKEW_JOIN_SQL = f"""
SELECT p.segment, count(*) AS orders,
       CAST(sum(o.total_amount) AS decimal(18, 2)) AS revenue_amount
FROM ({SKEW_ORDERS}) AS o
JOIN {{perf}}.customer_profile AS p ON o.customer_key = p.customer_key
GROUP BY p.segment
"""
SKEW_BROADCAST_SQL = SKEW_JOIN_SQL.replace(
    "SELECT p.segment", "SELECT /*+ BROADCAST(p) */ p.segment"
)
# Salting by hand: the hot key's orders are spread over SALT_BUCKETS values, and the profile's one
# hot row is repeated once per value, so each bucket meets it.
SKEW_SALT_SQL = f"""
WITH o AS (
  SELECT total_amount, customer_key,
         CASE WHEN customer_key = '{HOT_KEY}' THEN pmod(order_id, {SALT_BUCKETS}) ELSE 0 END AS salt
  FROM ({SKEW_ORDERS})),
p AS (
  SELECT customer_key, segment,
         explode(CASE WHEN customer_key = '{HOT_KEY}' THEN sequence(0, {SALT_BUCKETS - 1})
                      ELSE array(0) END) AS salt
  FROM {{perf}}.customer_profile)
SELECT p.segment, count(*) AS orders,
       CAST(sum(o.total_amount) AS decimal(18, 2)) AS revenue_amount
FROM o JOIN p ON o.customer_key = p.customer_key AND o.salt = p.salt
GROUP BY p.segment
"""
SKEW_SETTINGS = {"spark.sql.shuffle.partitions": "200"}
SKEW_QUERIES = ("skew_join", "skew_salt", "skew_broadcast")

BASELINE = "baseline"
# variant -> (Spark settings, which query). Only the settings listed are changed.
VARIANTS = {
    BASELINE: ({}, "revenue"),
    "aqe": (
        {
            "spark.sql.adaptive.coalescePartitions.parallelismFirst": "false",
            "spark.sql.adaptive.advisoryPartitionSizeInBytes": "32m",
            "spark.sql.shuffle.partitions": "800",
        },
        "revenue",
    ),
    "nobroadcast": (
        {
            "spark.sql.autoBroadcastJoinThreshold": "-1",
            # AQE would otherwise turn the join into a broadcast again at run time
            "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1",
        },
        "revenue",
    ),
    "dpp_off": ({"spark.sql.optimizer.dynamicPartitionPruning.enabled": "false"}, "last30"),
    "dpp_on": ({"spark.sql.optimizer.dynamicPartitionPruning.enabled": "true"}, "last30"),
    "dpp_flag_off": (
        {"spark.sql.optimizer.dynamicPartitionPruning.enabled": "false"}, "last30_flag"),
    "dpp_flag_on": (
        {"spark.sql.optimizer.dynamicPartitionPruning.enabled": "true"}, "last30_flag"),
}
LAST30_QUERIES = ("last30", "last30_flag")
VARIANTS.update({
    "skew_prep": (SKEW_SETTINGS, "skew_prep"),
    "skew_off": (
        {**SKEW_SETTINGS, "spark.sql.adaptive.skewJoin.enabled": "false"}, "skew_join"),
    "skew_aqe": (
        {
            **SKEW_SETTINGS,
            "spark.sql.adaptive.skewJoin.enabled": "true",
            # the hot partition is far below the default 256 MB, so lower the bar and split it
            # into pieces of the advisory size
            "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "32m",
            "spark.sql.adaptive.advisoryPartitionSizeInBytes": "16m",
        },
        "skew_join",
    ),
    "skew_salt": (
        {**SKEW_SETTINGS, "spark.sql.adaptive.skewJoin.enabled": "false"}, "skew_salt"),
    "skew_broadcast": (
        {**SKEW_SETTINGS, "spark.sql.adaptive.skewJoin.enabled": "false"}, "skew_broadcast"),
})
SKEW_SQL = {"skew_join": SKEW_JOIN_SQL, "skew_salt": SKEW_SALT_SQL,
            "skew_broadcast": SKEW_BROADCAST_SQL}
WINDOW_END = "2026-10-06"  # the newest order day in the perf copy (Silver's newest day)
WINDOW_DAYS = 30


def join_sql(stage):
    return JOIN_SQL.format(perf=f"glue.edp_{stage}_perf", silver=f"glue.edp_{stage}_silver")


def window(end, days=WINDOW_DAYS):
    """(first day, last day) of the `days` days ending on `end` (ISO dates), both included."""
    last = date.fromisoformat(end)
    return (last - timedelta(days=days - 1)).isoformat(), last.isoformat()


def last30_sql(stage, end=WINDOW_END, flag=False):
    start, end = window(end)
    template = LAST30_FLAG_SQL if flag else LAST30_SQL
    return template.format(perf=f"glue.edp_{stage}_perf", start=start, end=end)


def skew_sql(stage, query):
    """The SQL of a skew variant's query (skew_join, skew_salt or skew_broadcast)."""
    return SKEW_SQL[query].format(perf=f"glue.edp_{stage}_perf")


def profile_sql(stage):
    return PROFILE_SQL.format(perf=f"glue.edp_{stage}_perf")


def dim_date_sql(end=WINDOW_END):
    start, end = window(end)
    return DIM_DATE_SQL.format(start=start, end=end)


def parse_args(argv):
    parser = argparse.ArgumentParser()
    parser.add_argument("--stage", default="beta", choices=["beta"])  # beta only
    parser.add_argument("--silver_bucket", default=None)
    parser.add_argument("--variant", default=BASELINE, choices=sorted(VARIANTS))
    parser.add_argument("--window_end", default=WINDOW_END, type=date.fromisoformat)
    args, _ = parser.parse_known_args(argv)  # Glue adds its own arguments
    args.silver_bucket = args.silver_bucket or f"edp-{args.stage}-silver-{ACCOUNT}"
    args.window_end = args.window_end.isoformat()
    return args


def main(argv=None):
    # shipped with the job (--extra-py-files)
    from perf_build import build_session, table_location

    args = parse_args(sys.argv[1:] if argv is None else argv)
    spark = build_session(args.silver_bucket)
    settings, query = VARIANTS[args.variant]
    for key, value in settings.items():
        spark.conf.set(key, value)
    print(f"variant {args.variant}: {settings or 'no settings changed'}")
    perf = f"glue.edp_{args.stage}_perf"
    if query == "skew_prep":
        target = f"{perf}.customer_profile"
        (spark.sql(profile_sql(args.stage)).writeTo(target).using("iceberg")
            .tableProperty("location", table_location(args.silver_bucket, "customer_profile"))
            .createOrReplace())
        print("customer_profile rows", spark.table(target).count())
        spark.stop()
        return
    if query in SKEW_QUERIES:
        name, result = "orders_by_segment", spark.sql(skew_sql(args.stage, query))
    elif query in LAST30_QUERIES:
        # a small Iceberg table to join to, so the join side Spark prunes with is a real scan
        (spark.sql(dim_date_sql(args.window_end)).writeTo(f"{perf}.dim_date").using("iceberg")
            .tableProperty("location", table_location(args.silver_bucket, "dim_date"))
            .createOrReplace())
        sql = last30_sql(args.stage, args.window_end, flag=query == "last30_flag")
        name, result = "daily_orders_last30", spark.sql(sql)
    else:
        name, result = "daily_revenue_by_category", spark.sql(join_sql(args.stage))
    result.explain(mode="formatted")  # join types and runtime filters, in the job log
    target = f"{perf}.{name}"
    (result.writeTo(target).using("iceberg")
        .tableProperty("location", table_location(args.silver_bucket, name))
        .createOrReplace())
    print("result rows", spark.table(target).count())
    spark.stop()


if __name__ == "__main__":
    main()
