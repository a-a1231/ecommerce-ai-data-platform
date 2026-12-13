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
    if query in LAST30_QUERIES:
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
