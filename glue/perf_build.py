"""Perf copy: edp_<stage>_perf.orders and .order_items, built from Silver by replication.

    --copies 1811 --busy_share 0.2 --stage beta

Copy k of a Silver row gets ids + k * ID_OFFSET and its timestamps moved k days back, so the
copies spread over years of partitions (days(order_ts), like Silver) instead of piling into the
few days Silver has. About busy_share of the copied orders belong to one customer (BUSY_CUSTOMER),
for the skew task. Iceberg; the tables are replaced on every run.
Nothing at import time touches Spark, AWS or Glue.
"""

import argparse
import sys

ACCOUNT = "496744632397"
ID_OFFSET = 100_000  # above every Silver order_id and order_item_id (about 11k and 26k)
BUSY_CUSTOMER = "C9999999"
ORDER_TIMES = ("order_ts", "updated_at", "_change_ts")
ITEM_TIMES = ("created_at", "_change_ts")


def busy_condition(share):
    """Spark SQL: true for about `share` of the orders, decided by a hash of the new order_id."""
    return f"pmod(hash(order_id), 100) < {round(share * 100)}"


def table_location(bucket, table):
    return f"s3://{bucket}/_perf/{table}/"


def parse_args(argv):
    parser = argparse.ArgumentParser()
    parser.add_argument("--stage", default="beta", choices=["beta"])  # beta only
    parser.add_argument("--copies", type=int, required=True)
    parser.add_argument("--busy_share", type=float, default=0.2)
    parser.add_argument("--silver_bucket", default=None)
    args, _ = parser.parse_known_args(argv)  # Glue adds its own arguments
    if args.copies < 1:
        raise ValueError("--copies must be at least 1")
    if not 0 <= args.busy_share < 1:
        raise ValueError("--busy_share must be from 0 to 1")
    args.silver_bucket = args.silver_bucket or f"edp-{args.stage}-silver-{ACCOUNT}"
    return args


def replicate(spark, source, copies, time_columns):
    """Every row of `source` once per copy number k (a column the caller drops), with the
    timestamp columns moved k days back."""
    from pyspark.sql import functions as F

    ks = spark.range(copies).withColumnRenamed("id", "k")
    df = source.crossJoin(ks)
    for column in time_columns:
        df = df.withColumn(column, F.expr(f"{column} - make_dt_interval(cast(k as int))"))
    return df


def build_orders(spark, silver, copies, busy_share):
    from pyspark.sql import functions as F

    df = replicate(spark, spark.table(f"{silver}.orders"), copies, ORDER_TIMES)
    df = df.withColumn("order_id", F.col("order_id") + F.col("k") * ID_OFFSET)
    busy = F.when(F.expr(busy_condition(busy_share)), F.lit(BUSY_CUSTOMER))
    return df.withColumn("customer_id", busy.otherwise(F.col("customer_id"))).drop("k")


def build_items(spark, silver, copies):
    from pyspark.sql import functions as F

    df = replicate(spark, spark.table(f"{silver}.order_items"), copies, ITEM_TIMES)
    df = (df.withColumn("order_item_id", F.col("order_item_id") + F.col("k") * ID_OFFSET)
            .withColumn("order_id", F.col("order_id") + F.col("k") * ID_OFFSET))
    return df.drop("k")


def write(df, target, location, partition_column=None):
    from pyspark.sql import functions as F

    writer = df.writeTo(target).using("iceberg").tableProperty("location", location)
    if partition_column:
        writer = writer.partitionedBy(F.days(partition_column))
    writer.createOrReplace()


def build_session(bucket):
    from pyspark.sql import SparkSession

    return (SparkSession.builder
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.glue", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.glue.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
        .config("spark.sql.catalog.glue.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        # The default pool (50) ran out reading the 20M-row tables ("Timeout waiting for connection
        # from pool", seen twice). Raised so the baseline runs at all; it is not a tuning result.
        .config("spark.sql.catalog.glue.http-client.apache.max-connections", "500")
        .config("spark.sql.catalog.glue.warehouse", f"s3://{bucket}/warehouse/")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate())


def main(argv=None):
    args = parse_args(sys.argv[1:] if argv is None else argv)
    spark = build_session(args.silver_bucket)
    silver = f"glue.edp_{args.stage}_silver"
    perf = f"glue.edp_{args.stage}_perf"
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {perf}")
    orders = build_orders(spark, silver, args.copies, args.busy_share)
    write(orders, f"{perf}.orders", table_location(args.silver_bucket, "orders"), "order_ts")
    items = build_items(spark, silver, args.copies)
    write(items, f"{perf}.order_items", table_location(args.silver_bucket, "order_items"))
    for table in ("orders", "order_items"):
        print(table, spark.table(f"{perf}.{table}").count())
    # the busy share is checked afterwards in Athena: a count over the busy customer failed once
    # with "Timeout waiting for connection from pool" on 20M rows in this many files
    spark.stop()


if __name__ == "__main__":
    main()
