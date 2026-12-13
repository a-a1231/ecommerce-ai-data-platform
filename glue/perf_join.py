"""Perf join: daily revenue by category from orders x order_items x products on edp_<stage>_perf.

    --stage beta

The shape of the Gold aggregate agg_daily_sales_by_category, as plain Spark SQL, run on the perf
copy. Untuned on purpose (docs/numbers/p5-baseline.md): no hints, no config changes. The result
replaces edp_<stage>_perf.daily_revenue_by_category, so the run includes a write.
Nothing at import time touches Spark, AWS or Glue.
"""

import argparse
import sys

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


def join_sql(stage):
    return JOIN_SQL.format(perf=f"glue.edp_{stage}_perf", silver=f"glue.edp_{stage}_silver")


def parse_args(argv):
    parser = argparse.ArgumentParser()
    parser.add_argument("--stage", default="beta", choices=["beta"])  # beta only
    parser.add_argument("--silver_bucket", default=None)
    args, _ = parser.parse_known_args(argv)  # Glue adds its own arguments
    args.silver_bucket = args.silver_bucket or f"edp-{args.stage}-silver-{ACCOUNT}"
    return args


def main(argv=None):
    # shipped with the job (--extra-py-files)
    from perf_build import build_session, table_location

    args = parse_args(sys.argv[1:] if argv is None else argv)
    spark = build_session(args.silver_bucket)
    target = f"glue.edp_{args.stage}_perf.daily_revenue_by_category"
    result = spark.sql(join_sql(args.stage))
    (result.writeTo(target).using("iceberg")
        .tableProperty("location", table_location(args.silver_bucket, "daily_revenue_by_category"))
        .createOrReplace())
    print("result rows", spark.table(target).count())
    spark.stop()


if __name__ == "__main__":
    main()
