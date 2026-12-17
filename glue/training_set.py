"""Customer training set (Day 11 Task 5, docs/features.md "Training set"). Run BY HAND only.

    --stage beta  [--start_date D --end_date D]  |  --verify_run <run id>

Labels (sql/labels/customer_labels.sql): label(customer, D) = 1 if the customer has a COUNTED order
(order_revenue.counts_for_revenue, the live Gold colour, as known today) with a New York order day
in D+1..D+3, else 0; only customers with a row in customer_features_daily on D; only days with
D+3 <= the latest order day. -> edp_<stage>_features.customer_labels.

Features: the Feature Store OFFLINE table (edp_<stage>_featurestore.customer_features), deduplicated
to the latest api_invocation_time per (customer_id, event_time), then an AS-OF join: for each label
row the customer's latest record with event_time <= the end of D (a record from after D is never
seen). If that record is_deleted there is no training row (the count is logged).
-> edp_<stage>_features.customer_training_set.

Before anything is written: every row has feature_event_time <= end of D < label_time, one row per
(customer_id, feature_date), rows = labels - drops. A failure is logged, Spark stopped, the job
fails.

Reproducibility: a run record s3://<gold>/features/_runs/<run id>.json holds the snapshot id of
every input table read and of both outputs, and a checksum of the output rows. --verify_run <run id>
rebuilds in memory from those input snapshots (Iceberg time travel), compares the checksums, and
writes nothing. Nothing at import time touches Spark, AWS or Glue.
"""

import argparse
import faulthandler
import json
import sys
from datetime import UTC, date, datetime, timedelta

from feature_build import (
    HANG_DUMP_SECONDS,
    build_session,
    end_of_day,
    log,
    overwrite_condition,
    stop_spark,
    view_colour,
)

ACCOUNT = "496744632397"
REGION = "us-east-1"
HORIZON = 3  # the label looks at order days D+1..D+3
LABELS_TABLE = "customer_labels"
TRAINING_TABLE = "customer_training_set"
FEATURES = ("order_count_30d", "avg_order_value_90d", "return_rate_90d", "days_since_last_order")
LABEL_COLUMNS = ("customer_id", "feature_date", "label_time", "label")
TRAINING_COLUMNS = ("customer_id", "feature_date", *FEATURES, "feature_event_time", "label_time",
                    "label")
DDL = {
    LABELS_TABLE: "customer_id string, feature_date date, label_time timestamp, label int",
    TRAINING_TABLE: ("customer_id string, feature_date date, order_count_30d int, "
                     "avg_order_value_90d double, return_rate_90d double, "
                     "days_since_last_order int, feature_event_time timestamp, "
                     "label_time timestamp, label int"),
}
RUNS_PREFIX = "features/_runs/"


class TrainingSetError(Exception):
    """A check failed or a run cannot be reproduced: nothing was written."""


def parse_args(argv):
    parser = argparse.ArgumentParser()
    parser.add_argument("--stage", default="beta", choices=["beta", "gamma", "prod"])
    parser.add_argument("--start_date", default=None)
    parser.add_argument("--end_date", default=None)
    parser.add_argument("--verify_run", default=None)
    parser.add_argument("--gold_bucket", default=None)
    args, _ = parser.parse_known_args(argv)  # Glue adds its own arguments
    for name in ("start_date", "end_date"):
        value = getattr(args, name)
        if value is not None:
            setattr(args, name, date.fromisoformat(value))
    if args.start_date and args.end_date and args.start_date > args.end_date:
        raise ValueError("--start_date is after --end_date")
    if args.verify_run and (args.start_date or args.end_date):
        raise ValueError("--verify_run takes no dates: they are in the run record")
    args.gold_bucket = args.gold_bucket or f"edp-{args.stage}-gold-{ACCOUNT}"
    return args


def plan_range(start, end, first_feature_day, last_feature_day, latest_order_day):
    """(start, end) of the feature days to label, or None when there are none.

    Default: every feature day with D+3 <= the latest order day. An explicit end beyond that is an
    error (its labels would be incomplete), not silently cut."""
    if first_feature_day is None or latest_order_day is None:
        return None
    limit = latest_order_day - timedelta(days=HORIZON)
    if end is not None and end > limit:
        raise TrainingSetError(
            f"--end_date {end} is after {limit}: its labels need order days up to "
            f"{end + timedelta(days=HORIZON)}, the data ends {latest_order_day}")
    start = start or first_feature_day
    end = end or min(last_feature_day, limit)
    return (start, end) if start <= end else None


# ---------- the frames (pure Spark SQL on DataFrames: the tests call these) ----------


def build_labels(spark, features, orders, start, end):
    """labels DataFrame (customer_id, feature_date, label_time, label) for start..end.

    features: customer_id, feature_date. orders: customer_id, order_day, counts_for_revenue."""
    features.createOrReplaceTempView("t_features")
    orders.where("counts_for_revenue AND customer_id IS NOT NULL AND trim(customer_id) <> ''") \
        .select("customer_id", "order_day").distinct().createOrReplaceTempView("t_counted")
    return spark.sql(f"""
        SELECT customer_id, feature_date,
               {end_of_day(f"date_add(feature_date, {HORIZON})")} AS label_time, label
        FROM (
            SELECT f.customer_id, f.feature_date,
                   max(CASE WHEN c.customer_id IS NOT NULL THEN 1 ELSE 0 END) AS label
            FROM t_features f
            LEFT JOIN t_counted c ON c.customer_id = f.customer_id
                 AND c.order_day > f.feature_date
                 AND c.order_day <= date_add(f.feature_date, {HORIZON})
            WHERE f.feature_date >= DATE '{start}' AND f.feature_date <= DATE '{end}'
              AND f.customer_id IS NOT NULL AND trim(f.customer_id) <> ''
            GROUP BY f.customer_id, f.feature_date
        )
    """)


def dedupe_store(spark, store):
    """The offline store keeps every write: the latest api_invocation_time per (customer_id,
    event_time) is the record. event_time (an ISO-8601 string) becomes a timestamp."""
    store.createOrReplaceTempView("t_store_raw")
    return spark.sql(f"""
        SELECT customer_id, cast(event_time AS timestamp) AS event_ts, is_deleted,
               {', '.join(FEATURES)}
        FROM (SELECT *, row_number() OVER (PARTITION BY customer_id, event_time
                                           ORDER BY api_invocation_time DESC) AS rn
              FROM t_store_raw)
        WHERE rn = 1
    """)


def build_training(spark, labels, store):
    """(training DataFrame, drops) for the labels: the AS-OF join on the deduplicated store.

    For each label row the customer's latest record with event_time <= the end of D. If it is a
    delete there is no row ("deleted"); no record at all is "no_record". Drops is a dict."""
    dedupe_store(spark, store).createOrReplaceTempView("t_store")
    labels.createOrReplaceTempView("t_labels")
    asof = spark.sql(f"""
        SELECT customer_id, feature_date, label_time, label, event_ts, is_deleted,
               {', '.join(FEATURES)}
        FROM (
            SELECT l.customer_id, l.feature_date, l.label_time, l.label,
                   s.event_ts, s.is_deleted, {', '.join('s.' + f for f in FEATURES)},
                   row_number() OVER (PARTITION BY l.customer_id, l.feature_date
                                      ORDER BY s.event_ts DESC NULLS LAST) AS rn
            FROM t_labels l
            LEFT JOIN t_store s ON s.customer_id = l.customer_id
                 AND s.event_ts <= {end_of_day('l.feature_date')}
        ) WHERE rn = 1
    """).localCheckpoint()
    asof.createOrReplaceTempView("t_asof")
    counts = spark.sql("""
        SELECT count_if(event_ts IS NULL) AS no_record,
               count_if(event_ts IS NOT NULL AND coalesce(is_deleted, false)) AS deleted
        FROM t_asof""").first()
    training = spark.sql("""
        SELECT customer_id, feature_date,
               cast(order_count_30d AS int) AS order_count_30d,
               cast(avg_order_value_90d AS double) AS avg_order_value_90d,
               cast(return_rate_90d AS double) AS return_rate_90d,
               cast(days_since_last_order AS int) AS days_since_last_order,
               event_ts AS feature_event_time, label_time, cast(label AS int) AS label
        FROM t_asof WHERE event_ts IS NOT NULL AND NOT coalesce(is_deleted, false)
    """)
    return training, {"deleted": counts["deleted"], "no_record": counts["no_record"]}


def check_failures(spark, labels, training, drops):
    """Every failed check as a message (empty = all pass)."""
    failures = []
    training.createOrReplaceTempView("c_training")
    labels.createOrReplaceTempView("c_labels")
    bad = spark.sql(f"""
        SELECT
          count_if(NOT (feature_event_time <= {end_of_day('feature_date')}
                        AND {end_of_day('feature_date')} < label_time)) AS leak,
          count_if(label_time <> {end_of_day(f'date_add(feature_date, {HORIZON})')}) AS label_time,
          count_if(label IS NULL OR label NOT IN (0, 1)) AS label_value,
          count_if(customer_id IS NULL OR trim(customer_id) = '') AS blank,
          count(*) AS n, count(DISTINCT customer_id, feature_date) AS keys
        FROM c_training""").first()
    if bad["leak"]:
        failures.append(f"{bad['leak']} training row(s) with feature_event_time > end of D or "
                        "end of D >= label_time")
    if bad["label_time"]:
        failures.append(f"{bad['label_time']} row(s) whose label_time is not the end of "
                        f"D+{HORIZON}")
    if bad["label_value"]:
        failures.append(f"{bad['label_value']} row(s) with a label that is not 0 or 1")
    if bad["blank"]:
        failures.append(f"{bad['blank']} row(s) with a blank customer_id")
    if bad["n"] != bad["keys"]:
        failures.append(f"customer_id, feature_date is not unique ({bad['n'] - bad['keys']} "
                        "duplicate(s))")
    label_rows = spark.sql("SELECT count(*) AS n, count(DISTINCT customer_id, feature_date) AS k "
                           "FROM c_labels").first()
    if label_rows["n"] != label_rows["k"]:
        failures.append("labels: customer_id, feature_date is not unique")
    dropped = drops["deleted"] + drops["no_record"]
    if bad["n"] != label_rows["n"] - dropped:
        failures.append(f"{bad['n']} training rows != {label_rows['n']} labels - {dropped} "
                        "drops")
    return failures


def checksum(df, columns):
    """(rows, checksum) of a DataFrame: the sum of a 64-bit hash of every row's columns as text.
    It does not depend on the order of the rows."""
    parts = ", ".join(f"coalesce(cast({c} AS string), '~null~')" for c in columns)
    row = df.selectExpr(
        "count(*) AS n",
        f"cast(coalesce(sum(cast(xxhash64(concat_ws('|', {parts})) AS decimal(38, 0))), 0) "
        "AS string) AS sum").first()
    return row["n"], row["sum"]


def compare(record, labels_sum, training_sum, written_labels_sum=None, written_training_sum=None):
    """Failures of a verification: the rebuild (and, when given, the written snapshots) against
    the run record's checksums."""
    failures = []
    want = record["checksums"]
    for name, got in (("labels", labels_sum), ("training", training_sum)):
        if list(got) != list(want[name]):
            failures.append(f"{name}: rebuilt {list(got)} != recorded {list(want[name])}")
    for name, got in (("labels", written_labels_sum), ("training", written_training_sum)):
        if got is not None and list(got) != list(want[name]):
            failures.append(f"{name}: the written snapshot {list(got)} != recorded "
                            f"{list(want[name])}")
    return failures


# ---------- Iceberg: snapshots, reading, writing ----------


def current_snapshot(spark, table):
    row = spark.sql(f"SELECT snapshot_id FROM {table}.snapshots "
                    "ORDER BY committed_at DESC LIMIT 1").first()
    if row is None:
        raise TrainingSetError(f"{table} has no snapshot (empty table)")
    return row[0]


def read_at(spark, table, snapshot_id):
    return spark.read.format("iceberg").option("snapshot-id", str(snapshot_id)).load(table)


def live_colour_table(stage):
    """glue.edp_<stage>_gold_<colour>.order_revenue behind the Gold view (as feature_build)."""
    import boto3

    database = f"edp_{stage}_gold"
    view = boto3.client("glue", region_name=REGION).get_table(
        DatabaseName=database, Name="order_revenue")["Table"]
    colour = view_colour(view.get("ViewOriginalText"), database)
    if colour is None:
        raise TrainingSetError(f"cannot tell the live Gold colour from {database}.order_revenue")
    return f"glue.{database}_{colour}.order_revenue"


def input_tables(stage):
    return {"features": f"glue.edp_{stage}_features.customer_features_daily",
            "orders": live_colour_table(stage),
            "store": f"glue.edp_{stage}_featurestore.customer_features"}


def read_inputs(spark, tables, snapshots=None):
    """({name: DataFrame}, {name: {table, snapshot_id}}): every input at one snapshot (the current
    one unless `snapshots` names them: a verification)."""
    frames, used = {}, {}
    for name, table in tables.items():
        sid = snapshots[name]["snapshot_id"] if snapshots else current_snapshot(spark, table)
        frames[name] = read_at(spark, table, sid)
        used[name] = {"table": table, "snapshot_id": sid}
        log(f"input {name}: {table} @ snapshot {sid}")
    return frames, used


def compute(spark, frames, start, end):
    """(labels, training, drops, latest_order_day): both frames materialized, plan cut off."""
    labels = build_labels(spark, frames["features"].select("customer_id", "feature_date"),
                          frames["orders"].select("customer_id", "order_day", "counts_for_revenue"),
                          start, end).localCheckpoint()
    log(f"labels: {labels.count()} row(s) for {start}..{end}")
    training, drops = build_training(spark, labels, frames["store"])
    training = training.localCheckpoint()
    log(f"training: {training.count()} row(s); dropped {drops['deleted']} (latest record is a "
        f"delete) and {drops['no_record']} (no record up to the end of D)")
    return labels, training, drops


def write(spark, catalog_db, table, df, location, start, end):
    log(f"{table}: CREATE TABLE IF NOT EXISTS")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {catalog_db}.{table} ({DDL[table]}) USING iceberg "
              f"PARTITIONED BY (feature_date) LOCATION '{location}/{table}'")
    log(f"{table}: overwriting {start}..{end}")
    from pyspark.sql import functions as F

    df.writeTo(f"{catalog_db}.{table}").overwrite(F.expr(overwrite_condition(start, end)))
    log(f"{table}: overwrite committed")
    # the commit dropped the Glue description and column comments: put them back
    import feature_docs

    feature_docs.apply_after_write(catalog_db.removeprefix("glue."), table, log=log)


def run_id_now():
    return f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}-training-set"


def run_record(run_id, args, start, end, used, latest_order_day, drops, rows, sums, outputs):
    return {
        "run_id": run_id, "stage": args.stage, "start_date": start.isoformat(),
        "end_date": end.isoformat(), "latest_order_day": latest_order_day.isoformat(),
        "created_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "inputs": used, "outputs": outputs, "drops": drops,
        "rows": rows, "checksums": {k: list(v) for k, v in sums.items()},
    }


def put_record(s3, bucket, record):
    key = f"{RUNS_PREFIX}{record['run_id']}.json"
    s3.put_object(Bucket=bucket, Key=key, ContentType="application/json",
                  Body=json.dumps(record, sort_keys=True, indent=1).encode())
    return key


def get_record(s3, bucket, run_id):
    key = f"{RUNS_PREFIX}{run_id}.json"
    try:
        body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    except s3.exceptions.NoSuchKey:
        raise TrainingSetError(f"no run record s3://{bucket}/{key}") from None
    return json.loads(body)


# ---------- the job ----------


def build(spark, args):
    import boto3

    s3 = boto3.client("s3", region_name=REGION)
    features = f"glue.edp_{args.stage}_features"
    location = f"s3://{args.gold_bucket}/features"
    tables = input_tables(args.stage)
    frames, used = read_inputs(spark, tables)
    span = frames["features"].agg({"feature_date": "min"}).first()[0], \
        frames["features"].agg({"feature_date": "max"}).first()[0]
    latest = frames["orders"].agg({"order_day": "max"}).first()[0]
    plan = plan_range(args.start_date, args.end_date, span[0], span[1], latest)
    if plan is None:
        log("no day to label")
        return
    start, end = plan
    log(f"training set {start}..{end} (latest order day {latest})")
    labels, training, drops = compute(spark, frames, start, end)
    failures = check_failures(spark, labels, training, drops)
    log(f"checks done: {len(failures)} failure(s)")
    if failures:
        for failure in failures:
            log(f"CHECK FAILED: {failure}")
        raise TrainingSetError("; ".join(failures))
    sums = {"labels": checksum(labels, LABEL_COLUMNS),
            "training": checksum(training, TRAINING_COLUMNS)}
    log(f"checksums: labels {sums['labels']}, training {sums['training']}")
    write(spark, features, LABELS_TABLE, labels, location, start, end)
    write(spark, features, TRAINING_TABLE, training, location, start, end)
    outputs = {}
    for name, table in (("labels", LABELS_TABLE), ("training", TRAINING_TABLE)):
        full = f"{features}.{table}"
        outputs[name] = {"table": full, "snapshot_id": current_snapshot(spark, full)}
    run_id = run_id_now()
    record = run_record(run_id, args, start, end, used, latest, drops,
                        {"labels": sums["labels"][0], "training": sums["training"][0]}, sums,
                        outputs)
    key = put_record(s3, args.gold_bucket, record)
    log(f"run record: s3://{args.gold_bucket}/{key}")
    log(f"RUN ID: {run_id}")


def verify(spark, args):
    import boto3

    s3 = boto3.client("s3", region_name=REGION)
    record = get_record(s3, args.gold_bucket, args.verify_run)
    start, end = date.fromisoformat(record["start_date"]), date.fromisoformat(record["end_date"])
    log(f"verifying {record['run_id']} ({start}..{end}): rebuilding from the recorded snapshots")
    tables = {name: item["table"] for name, item in record["inputs"].items()}
    frames, _ = read_inputs(spark, tables, snapshots=record["inputs"])
    labels, training, drops = compute(spark, frames, start, end)
    if drops != record["drops"]:
        raise TrainingSetError(f"drops {drops} != recorded {record['drops']}")
    got = {"labels": checksum(labels, LABEL_COLUMNS),
           "training": checksum(training, TRAINING_COLUMNS)}
    written = {}
    for name, columns in (("labels", LABEL_COLUMNS), ("training", TRAINING_COLUMNS)):
        out = record["outputs"][name]
        old = read_at(spark, out["table"], out["snapshot_id"]).where(
            overwrite_condition(start, end))
        written[name] = checksum(old, columns)
    failures = compare(record, got["labels"], got["training"], written["labels"],
                       written["training"])
    for failure in failures:
        log(f"VERIFY FAILED: {failure}")
    if failures:
        raise TrainingSetError("; ".join(failures))
    log(f"VERIFY OK: rebuilt labels {got['labels']} and training {got['training']} equal the run "
        "record and its written snapshots; nothing written")


def run(args):
    spark = build_session(args.gold_bucket)
    try:
        (verify if args.verify_run else build)(spark, args)
    except BaseException as err:  # the message first, then (finally) the clean stop, then raise
        log(f"FAILED: {type(err).__name__}: {err}")
        raise
    finally:
        faulthandler.cancel_dump_traceback_later()
        stop_spark(spark)


def main(argv=None):
    try:
        faulthandler.dump_traceback_later(HANG_DUMP_SECONDS, repeat=True, file=sys.stderr)
    except (AttributeError, ValueError, OSError):
        pass
    try:
        run(parse_args(sys.argv[1:] if argv is None else argv))
    finally:
        faulthandler.cancel_dump_traceback_later()


if __name__ == "__main__":
    main()
