"""Daily ML features (Day 11, docs/features.md): Silver -> two Iceberg tables.

The tables are in edp_<stage>_features.

    --stage beta  [--start_date 2026-10-01 --end_date 2026-10-06]  (New York dates, inclusive)

One row per business day (calendar day, America/New_York) per entity, as known at the END of that
day (event_time). Silver keeps only the latest version of a row, so "as known at event_time" is
rebuilt from the business timestamp of each event, and only events with a timestamp <= event_time
are used:
  order placed       orders.order_ts
  payment captured   payments.payment_ts (status captured, partially_refunded or refunded)
  order cancelled    order_status.cancelled_at (status cancelled); orders.updated_at when only
                     orders.status says cancelled; order_ts if neither is dated
  refund             returns_refunds.refund_ts (amount refund_amount); the rest of
                     payments.refund_amount (a full refund, a cancellation) at payments.updated_at
  return             returns_refunds.return_ts
orders.is_test and every _is_valid are fixed attributes (is_test is set when the order is placed
and no change touches it; _is_valid is the flag of the row's latest load).
A row is frozen once written: a later cancellation or refund changes only the rows from the day
it is known, because the default range is only the days after the last day written.

Steps: read_sources -> build_features (pure Spark SQL on views) -> checks (Deequ + plain) ->
write (one atomic Iceberg overwrite of the range's partitions per table). A critical check failure
raises before anything is written; the failed job is the alert (the state machine and Airflow send
it). Nothing at import time touches Spark, AWS or Glue.
"""

import argparse
import base64
import faulthandler
import json
import os
import re
import sys
from datetime import UTC, date, datetime, timedelta

os.environ["SPARK_VERSION"] = "3.5"  # pydeequ reads this when imported (Glue 5.0 is Spark 3.5.4)

ACCOUNT = "496744632397"
BUSINESS_TZ = "America/New_York"  # same day as dbt/macros/to_eastern_date.sql
WINDOW_SHORT = 30  # order_count_30d
WINDOW_LONG = 90  # the 90-day features
MIN_UNITS = 5  # product_return_rate_90d is null below this many units sold
BAND = (0.8, 1.5)  # a day's rows over the previous day's rows
BAND_MIN_ROWS = 20  # below this many rows the band says nothing
COUNTED = ("captured", "partially_refunded", "refunded")  # payment statuses of a captured payment
CUSTOMER_TABLE = "customer_features_daily"
PRODUCT_TABLE = "product_features_daily"
TABLES = (CUSTOMER_TABLE, PRODUCT_TABLE)
CUSTOMER_COLUMNS = ("customer_id", "feature_date", "event_time", "order_count_30d",
                    "avg_order_value_90d", "return_rate_90d", "days_since_last_order")
PRODUCT_COLUMNS = ("product_id", "feature_date", "event_time", "product_return_rate_90d")
# The tables as Iceberg creates them (the DDL is the contract the Feature Store step reads).
DDL = {
    CUSTOMER_TABLE: ("customer_id string, feature_date date, event_time timestamp, "
                     "order_count_30d int, avg_order_value_90d double, return_rate_90d double, "
                     "days_since_last_order int"),
    PRODUCT_TABLE: ("product_id bigint, feature_date date, event_time timestamp, "
                    "product_return_rate_90d double"),
}


def log(message):
    """A timestamped line on stdout: a hang shows the last step reached."""
    print(f"[{datetime.now(UTC):%H:%M:%S}] {message}", flush=True)


class FeatureCheckError(Exception):
    """A critical check failed: nothing was written."""


def parse_args(argv):
    parser = argparse.ArgumentParser()
    parser.add_argument("--stage", default="beta", choices=["beta", "gamma", "prod"])
    parser.add_argument("--start_date", default=None)
    parser.add_argument("--end_date", default=None)
    parser.add_argument("--gold_bucket", default=None)
    args, _ = parser.parse_known_args(argv)  # Glue adds its own arguments
    for name in ("start_date", "end_date"):
        value = getattr(args, name)
        if value is not None:
            setattr(args, name, date.fromisoformat(value))
    if args.start_date and args.end_date and args.start_date > args.end_date:
        raise ValueError("--start_date is after --end_date")
    args.gold_bucket = args.gold_bucket or f"edp-{args.stage}-gold-{ACCOUNT}"
    return args


def plan_range(start, end, last_written, first_day, latest_day):
    """(start, end) of the days to build, or None for "no new day".

    Without --start_date: the day after the last day written (the first day with an order when
    nothing is written yet). Without --end_date: the latest order date. None, None for latest_day
    means there are no orders at all.
    """
    if latest_day is None:
        return None
    start = start or ((last_written + timedelta(days=1)) if last_written else first_day)
    end = end or latest_day
    return (start, end) if start <= end else None


def eastern_day(column):
    return f"to_date(from_utc_timestamp({column}, '{BUSINESS_TZ}'))"


def end_of_day(day_column):
    """The last millisecond of an America/New_York day, as a UTC timestamp."""
    return (f"to_utc_timestamp(to_timestamp(concat(cast(date_add({day_column}, 1) AS string), "
            f"' 00:00:00')), '{BUSINESS_TZ}') - INTERVAL 1 MILLISECOND")


# ---------- reading ----------


def materialize(spark, sql, name):
    """Run `sql` now and register the rows as temp view `name`, with the plan cut off.

    Without this every view repeats the plan of the views below it, and the driver planned the
    nested SQL for 27 minutes on the first beta run (nothing ran on the executors). A local
    checkpoint keeps the (small) rows on the executors and starts the next plan from them."""
    spark.sql(sql).localCheckpoint().createOrReplaceTempView(name)


def register_sources(spark, silver):
    """Temp views over the valid Silver rows, each table read once (`silver` = catalog database)."""
    for name in ("orders", "order_status", "payments", "order_items", "returns_refunds"):
        materialize(spark, f"SELECT * FROM {silver}.{name} WHERE _is_valid", f"src_{name}")


def prepare(spark):
    """The per-order facts that do not depend on the day, as temp views f_*."""
    materialize(spark, f"""
        SELECT o.order_id, o.customer_id, o.order_ts,
               {eastern_day('o.order_ts')} AS order_day,
               o.total_amount, o.discount_amount,
               CASE WHEN coalesce(o.status, '') = 'cancelled'
                         OR coalesce(s.status, '') = 'cancelled'
                    THEN coalesce(
                        least(CASE WHEN s.status = 'cancelled'
                                   THEN coalesce(s.cancelled_at, s.updated_at) END,
                              CASE WHEN o.status = 'cancelled' THEN o.updated_at END),
                        o.order_ts)
               END AS cancel_ts
        FROM src_orders o LEFT JOIN src_order_status s ON s.order_id = o.order_id
        WHERE NOT coalesce(o.is_test, false)
    """, "f_orders_base")
    captured = ", ".join(f"'{s}'" for s in COUNTED)
    materialize(spark, f"""
        SELECT order_id, min(payment_ts) AS capture_ts
        FROM src_payments WHERE payment_status IN ({captured}) GROUP BY order_id
    """, "f_capture")
    materialize(spark, """
        SELECT b.*, c.capture_ts
        FROM f_orders_base b LEFT JOIN f_capture c ON c.order_id = b.order_id
    """, "f_orders")
    # What was paid and refunded, as dated events. Refunds: each returns_refunds amount at its own
    # refund_ts; whatever payments.refund_amount holds beyond them (a full refund, a cancellation)
    # at the payment's last change.
    materialize(spark, """
        SELECT order_id, payment_ts AS ts, amount FROM src_payments WHERE payment_status <> 'failed'
    """, "f_pay_events")
    materialize(spark, """
        WITH dated AS (
            SELECT order_id, refund_ts AS ts, coalesce(refund_amount, 0) AS amount
            FROM src_returns_refunds WHERE refund_ts IS NOT NULL
        ), pay AS (
            SELECT order_id, sum(coalesce(refund_amount, 0)) AS refunded, max(updated_at) AS ts
            FROM src_payments GROUP BY order_id
        ), rest AS (
            SELECT p.order_id, p.ts,
                   greatest(p.refunded - coalesce(d.amount, 0), 0) AS amount
            FROM pay p LEFT JOIN (SELECT order_id, sum(amount) AS amount FROM dated GROUP BY 1) d
                 ON d.order_id = p.order_id
        )
        SELECT order_id, ts, amount FROM dated
        UNION ALL SELECT order_id, ts, amount FROM rest WHERE amount > 0
    """, "f_refund_events")
    materialize(spark, """
        SELECT i.order_item_id, i.order_id, i.product_id, i.quantity,
               r.first_return_ts
        FROM src_order_items i
        LEFT JOIN (SELECT order_item_id, min(return_ts) AS first_return_ts
                   FROM src_returns_refunds GROUP BY order_item_id) r
             ON r.order_item_id = i.order_item_id
    """, "f_items")


# ---------- the rules, as of each day ----------


def counted_orders(spark, days_view, name):
    """temp view `name`: one row per (day in days_view, order) for the orders counted as of the
    day's event_time, with its value then. days_view has feature_date and event_time.

    Counted = the Day 5 revenue rules at that time: valid, not test (both fixed), placed, not
    cancelled and with a captured payment, all by event_time. value = net revenue by event_time
    (the order_revenue.sql formula, with the payments and refunds known by then)."""
    materialize(spark, f"""
        SELECT d.feature_date, d.event_time, o.order_id, o.customer_id, o.order_day,
               o.total_amount, o.discount_amount
        FROM {days_view} d JOIN f_orders o ON o.order_ts <= d.event_time
        WHERE (o.cancel_ts IS NULL OR o.cancel_ts > d.event_time)
          AND o.capture_ts <= d.event_time
    """, f"{name}_orders")
    materialize(spark, f"""
        SELECT c.feature_date, c.order_id, sum(e.amount) AS paid
        FROM {name}_orders c JOIN f_pay_events e
             ON e.order_id = c.order_id AND e.ts <= c.event_time
        GROUP BY c.feature_date, c.order_id
    """, f"{name}_paid")
    materialize(spark, f"""
        SELECT c.feature_date, c.order_id, sum(e.amount) AS refunded
        FROM {name}_orders c JOIN f_refund_events e
             ON e.order_id = c.order_id AND e.ts <= c.event_time
        GROUP BY c.feature_date, c.order_id
    """, f"{name}_refunded")
    materialize(spark, f"""
        SELECT c.feature_date, c.event_time, c.order_id, c.customer_id, c.order_day,
               cast(round(
                   (c.total_amount - c.discount_amount) - cast(coalesce(
                       r.refunded * (c.total_amount - c.discount_amount) / nullif(p.paid, 0), 0)
                       AS decimal(12, 2)), 2) AS decimal(12, 2)) AS net_revenue
        FROM {name}_orders c
        LEFT JOIN {name}_paid p ON p.feature_date = c.feature_date AND p.order_id = c.order_id
        LEFT JOIN {name}_refunded r ON r.feature_date = c.feature_date AND r.order_id = c.order_id
    """, name)


def build_features(spark, start, end):
    """(customer DataFrame, product DataFrame) for the days start..end, both inclusive."""
    materialize(spark, f"""
        SELECT d AS feature_date, {end_of_day('d')} AS event_time
        FROM (SELECT explode(sequence(DATE '{start}', DATE '{end}')) AS d)
    """, "f_days")
    counted_orders(spark, "f_days", "f_counted")
    # the lines of the counted orders, as of each day: whole-line returns known by event_time
    materialize(spark, """
        SELECT c.feature_date, c.customer_id, c.order_id, c.order_day, i.product_id, i.quantity,
               CASE WHEN i.first_return_ts <= c.event_time THEN i.quantity ELSE 0 END AS returned
        FROM f_counted c JOIN f_items i ON i.order_id = c.order_id
    """, "f_lines")
    # Orders with no customer count for revenue (and in the reconciliation) but give no customer
    # feature row: a blank id is not a customer, and Feature Store refuses it.
    anonymous = spark.sql("""
        SELECT count(DISTINCT feature_date) AS days, count(DISTINCT order_id) AS orders
        FROM f_counted WHERE customer_id IS NULL OR trim(customer_id) = ''""").first()
    log(f"customer features: skipping orders with no customer id ({anonymous['orders']} orders "
        f"on {anonymous['days']} day(s), no feature row)")
    customers = spark.sql(f"""
        WITH orders AS (
            SELECT customer_id, feature_date, event_time,
                   count(CASE WHEN order_day > date_sub(feature_date, {WINDOW_SHORT}) THEN 1 END)
                       AS order_count_30d,
                   avg(CASE WHEN order_day > date_sub(feature_date, {WINDOW_LONG})
                            THEN net_revenue END) AS avg_value,
                   datediff(feature_date, max(order_day)) AS days_since_last_order
            FROM f_counted WHERE customer_id IS NOT NULL AND trim(customer_id) <> ''
            GROUP BY customer_id, feature_date, event_time
        ), units AS (
            SELECT customer_id, feature_date,
                   sum(CASE WHEN order_day > date_sub(feature_date, {WINDOW_LONG})
                            THEN quantity END) AS sold,
                   sum(CASE WHEN order_day > date_sub(feature_date, {WINDOW_LONG})
                            THEN returned END) AS returned
            FROM f_lines WHERE customer_id IS NOT NULL AND trim(customer_id) <> ''
            GROUP BY customer_id, feature_date
        )
        SELECT o.customer_id, o.feature_date, o.event_time,
               cast(o.order_count_30d AS int) AS order_count_30d,
               cast(o.avg_value AS double) AS avg_order_value_90d,
               cast(u.returned AS double) / nullif(u.sold, 0) AS return_rate_90d,
               cast(o.days_since_last_order AS int) AS days_since_last_order
        FROM orders o LEFT JOIN units u
             ON u.customer_id = o.customer_id AND u.feature_date = o.feature_date
    """)
    products = spark.sql(f"""
        SELECT l.product_id, l.feature_date, d.event_time,
               CASE WHEN sum(CASE WHEN l.order_day > date_sub(l.feature_date, {WINDOW_LONG})
                                  THEN l.quantity END) >= {MIN_UNITS}
                    THEN cast(sum(CASE WHEN l.order_day > date_sub(l.feature_date, {WINDOW_LONG})
                                       THEN l.returned END) AS double)
                         / sum(CASE WHEN l.order_day > date_sub(l.feature_date, {WINDOW_LONG})
                                    THEN l.quantity END)
               END AS product_return_rate_90d
        FROM f_lines l JOIN f_days d ON d.feature_date = l.feature_date
        WHERE l.product_id IS NOT NULL
        GROUP BY l.product_id, l.feature_date, d.event_time
    """)
    return (customers.select(*CUSTOMER_COLUMNS).localCheckpoint(),
            products.select(*PRODUCT_COLUMNS).localCheckpoint())


# ---------- checks ----------


def deequ_rules(entity, columns):
    """[(name, constraint)] for one table; constraint adds itself to a pydeequ Check."""
    def one(value):
        return value == 1.0

    rules = [(f"unique ({entity}, feature_date)",
              lambda c: c.hasUniqueness([entity, "feature_date"], one))]
    for column in (entity, "feature_date", "event_time"):
        rules.append((f"{column} not null", lambda c, col=column: c.isComplete(col)))
    if entity == "customer_id":
        rules.append(("customer_id not blank", lambda c: c.satisfies(
            "customer_id IS NOT NULL AND trim(customer_id) <> ''", "customer_id not blank", one)))
    for column in columns:
        if column.endswith("_rate_90d"):
            cond = f"{column} IS NULL OR ({column} >= 0 AND {column} <= 1)"
            rules.append((f"{column} in [0, 1] or null",
                          lambda c, q=cond, n=column: c.satisfies(q, n + " range", one)))
        else:  # counts, values and days
            rules.append((f"{column} >= 0",
                          lambda c, col=column: c.isNonNegative(col, one)))
    return rules


def run_deequ(df, rules):
    """[(rule, passed, detail)]. Deequ cannot check an empty frame: an empty day set passes."""
    if df.isEmpty():
        return [(name, True, "no rows") for name, _ in rules]
    from pydeequ.checks import Check, CheckLevel
    from pydeequ.verification import VerificationResult, VerificationSuite

    spark = df.sparkSession
    run = VerificationSuite(spark).onData(df)
    for name, constraint in rules:
        run = run.addCheck(constraint(Check(spark, CheckLevel.Error, name)))
    result = run.run()
    rows = VerificationResult.checkResultsAsDataFrame(spark, result).collect()
    got = {r["check"]: r for r in rows}
    out = []
    for name, _ in rules:
        row = got.get(name)
        if row is None:  # fail closed
            out.append((name, False, "not evaluated"))
        else:
            out.append((name, row["constraint_status"] == "Success", row["constraint_message"]))
    return out


def band_failures(counts, previous):
    """The first day of the range against the last day already written before it, nothing else.

    counts: {date: rows} of the range. previous: (day, rows) of the last day written before the
    range, or None (a first backfill: nothing to compare with). Days inside one run are not
    compared with each other: rows are cumulative, so the first days of a history grow fast."""
    if previous is None or not counts:
        return []
    before_day, before = previous
    first = min(counts)
    rows = counts[first]
    if before >= BAND_MIN_ROWS and not BAND[0] * before <= rows <= BAND[1] * before:
        return [f"{first}: {rows} rows after {before} on {before_day} "
                f"(band {BAND[0]}-{BAND[1]})"]
    return []


def reconcile(spark, ours, theirs):
    """Compare the orders counted by this job with dbt order_revenue's counts_for_revenue.

    ours/theirs: DataFrames with order_id and net_revenue. Returns a list of failure texts; empty
    when the order sets are equal and the net revenue of every order is equal."""
    only_ours = ours.select("order_id").subtract(theirs.select("order_id")).count()
    only_theirs = theirs.select("order_id").subtract(ours.select("order_id")).count()
    failures = []
    if only_ours or only_theirs:
        failures.append(f"counted orders differ: {only_ours} only here, {only_theirs} only in "
                        f"order_revenue ({ours.count()} here, {theirs.count()} there)")
    different = ours.alias("a").join(theirs.alias("b"), "order_id").where(
        "a.net_revenue <> b.net_revenue").count()
    if different:
        failures.append(f"net revenue differs on {different} order(s)")
    return failures


def reconciliation_frame(spark, last_day, cutoff_sql):
    """The orders this job counts as of the data-wide cutoff (the latest event in Silver, never
    before the end of the latest order day), with their net revenue. Same rules as every day."""
    spark.sql(f"SELECT DATE '{last_day}' AS feature_date, {cutoff_sql} AS event_time"
              ).createOrReplaceTempView("f_recon_day")
    counted_orders(spark, "f_recon_day", "f_recon")
    return spark.table("f_recon").select("order_id", "net_revenue").localCheckpoint()


def view_colour(view_text, database):
    """The colour ("blue" or "green") a Presto/Athena view selects from, or None. The same rule as
    dbt/gold_colour.py (tests/test_feature_build.py checks they agree)."""
    if not view_text:
        return None
    text = view_text
    match = re.search(r"/\* Presto View: (.*?) \*/", view_text, re.S)
    if match:
        text = json.loads(base64.b64decode(match.group(1))).get("originalSql", "")
    found = re.findall(rf"{re.escape(database)}_(blue|green)\b", text)
    return found[0] if found else None


def live_order_revenue(spark, stage):
    """order_revenue rows that count for revenue, from the live Gold colour table."""
    import boto3

    database = f"edp_{stage}_gold"
    view = boto3.client("glue", region_name="us-east-1").get_table(
        DatabaseName=database, Name="order_revenue")["Table"]
    colour = view_colour(view.get("ViewOriginalText"), database)
    if colour is None:
        raise FeatureCheckError(f"cannot tell the live Gold colour from {database}.order_revenue")
    return spark.table(f"glue.{database}_{colour}.order_revenue").where(
        "counts_for_revenue").select("order_id", "net_revenue")


def check_all(spark, customers, products, previous, theirs, last_day):
    """Run every check; raise FeatureCheckError listing all failures. Nothing is written before
    this returns. `previous` is {table: (day, rows) of the last day written before the range}."""
    failures = []
    frames = ((CUSTOMER_TABLE, "customer_id", customers, CUSTOMER_COLUMNS),
              (PRODUCT_TABLE, "product_id", products, PRODUCT_COLUMNS))
    for table, entity, df, columns in frames:
        df = df.cache()
        log(f"checks {table}: Deequ")
        rules = deequ_rules(entity, [c for c in columns if c not in (entity, "feature_date",
                                                                      "event_time")])
        failures += [f"{table}: {n}: {d}" for n, ok, d in run_deequ(df, rules) if not ok]
        log(f"checks {table}: row-count band")
        counts = {r["feature_date"]: r["n"] for r in df.groupBy("feature_date").count()
                  .withColumnRenamed("count", "n").collect()}
        failures += [f"{table}: {f}" for f in band_failures(counts, previous.get(table))]
    # the latest data day: the job's counted orders equal dbt's, exactly
    cutoff = ("greatest(" + ", ".join(
        [end_of_day(f"DATE '{last_day}'")]
        + [f"(SELECT max({c}) FROM {v})" for v, c in (
            ("src_orders", "order_ts"), ("src_orders", "updated_at"),
            ("src_payments", "payment_ts"), ("src_payments", "updated_at"),
            ("src_order_status", "cancelled_at"), ("src_order_status", "updated_at"),
            ("src_returns_refunds", "return_ts"), ("src_returns_refunds", "refund_ts"))]) + ")")
    log("reconciliation: counting the orders as of the cutoff")
    ours = reconciliation_frame(spark, last_day, cutoff)
    failures += [f"reconciliation with order_revenue: {f}" for f in reconcile(spark, ours, theirs)]
    log(f"checks done: {len(failures)} failure(s)")
    for failure in failures:  # each one in the log first: the job's error may not be read
        log(f"CHECK FAILED: {failure}")
    if failures:
        raise FeatureCheckError("; ".join(failures))


# ---------- writing ----------


def overwrite_condition(start, end):
    return f"feature_date >= DATE '{start}' AND feature_date <= DATE '{end}'"


def write(spark, catalog_db, table, df, location, start, end):
    """Create the table if missing, then replace exactly the partitions start..end in one commit."""
    log(f"{table}: CREATE TABLE IF NOT EXISTS")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {catalog_db}.{table} ({DDL[table]}) USING iceberg "
              f"PARTITIONED BY (feature_date) LOCATION '{location}/{table}'")
    log(f"{table}: table ready, overwriting {start}..{end}")
    from pyspark.sql import functions as F

    df.writeTo(f"{catalog_db}.{table}").overwrite(F.expr(overwrite_condition(start, end)))
    log(f"{table}: overwrite committed")
    # the commit dropped the Glue description and column comments: put them back (feature_docs.py)
    import feature_docs

    feature_docs.apply_after_write(catalog_db.removeprefix("glue."), table, log=log)


def read_state(spark, catalog_db):
    """{table: last feature_date written} of the tables that exist (CDK makes the database)."""
    state = {}
    for table in TABLES:
        if spark.catalog.tableExists(f"{catalog_db}.{table}"):
            row = spark.table(f"{catalog_db}.{table}").agg({"feature_date": "max"}).first()
            state[table] = row[0]
    return state


def last_written_before(spark, catalog_db, table, start):
    """(day, rows) of the last feature_date in the table before `start`, or None when there is
    none (nothing to compare with)."""
    old = spark.table(f"{catalog_db}.{table}").where(f"feature_date < DATE '{start}'")
    day = old.agg({"feature_date": "max"}).first()[0]
    if day is None:
        return None
    return day, old.where(f"feature_date = DATE '{day}'").count()


def build_session(bucket):
    from pyspark.sql import SparkSession

    return (SparkSession.builder
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.glue", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.glue.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
        .config("spark.sql.catalog.glue.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        # The default pool (50) can run out under many Iceberg scans (as in iceberg_maintenance.py
        # and perf_build.py, #51); a write that waits for a connection waits silently.
        .config("spark.sql.catalog.glue.http-client.apache.max-connections", "500")
        .config("spark.sql.catalog.glue.warehouse", f"s3://{bucket}/features/")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate())


def stop_spark(spark):
    """pydeequ's assertions start a py4j callback server; left running it keeps the process
    alive, so a failed run never ended (the same as silver_dq.stop_spark)."""
    try:
        spark.sparkContext._gateway.shutdown_callback_server()
    finally:
        spark.stop()


HANG_DUMP_SECONDS = 300  # a hang prints the Python stack of every thread this often


def main(argv=None):
    try:  # stderr is a real file on Glue; under a test runner it may not be
        faulthandler.dump_traceback_later(HANG_DUMP_SECONDS, repeat=True, file=sys.stderr)
    except (AttributeError, ValueError, OSError):
        pass
    try:
        run(parse_args(sys.argv[1:] if argv is None else argv))
    finally:
        faulthandler.cancel_dump_traceback_later()


def run(args):
    spark = build_session(args.gold_bucket)
    try:
        build(spark, args)
    except BaseException as err:  # the message first, then (finally) the clean stop, then raise
        log(f"FAILED: {type(err).__name__}: {err}")
        raise
    finally:
        faulthandler.cancel_dump_traceback_later()
        stop_spark(spark)


def build(spark, args):
    silver = f"glue.edp_{args.stage}_silver"
    features = f"glue.edp_{args.stage}_features"
    location = f"s3://{args.gold_bucket}/features"
    log("sources: reading Silver")
    register_sources(spark, silver)
    span = spark.sql(f"SELECT min({eastern_day('order_ts')}) AS first, "
                     f"max({eastern_day('order_ts')}) AS last FROM src_orders "
                     "WHERE NOT coalesce(is_test, false)").first()
    state = read_state(spark, features)
    # both tables must have the day: the earlier last day is where to continue
    last_written = min(state.values()) if len(state) == len(TABLES) and all(
        state.values()) else None
    plan = plan_range(args.start_date, args.end_date, last_written, span["first"], span["last"])
    if plan is None:
        log("no new day")
        return
    start, end = plan
    log(f"building {start}..{end}")
    log("prepare")
    prepare(spark)
    log("build features")
    customers, products = build_features(spark, start, end)
    previous = {t: last_written_before(spark, features, t, start) for t in state}
    theirs = live_order_revenue(spark, args.stage)
    log("checks")
    check_all(spark, customers, products, previous, theirs, span["last"])
    write(spark, features, CUSTOMER_TABLE, customers, location, start, end)
    write(spark, features, PRODUCT_TABLE, products, location, start, end)
    for table in TABLES:
        done = spark.table(f"{features}.{table}").where(overwrite_condition(start, end))
        log(f"{table}: {done.count()} rows in {start}..{end}")


if __name__ == "__main__":
    main()
