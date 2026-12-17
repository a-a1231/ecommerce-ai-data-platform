"""Daily features -> SageMaker Feature Store (Day 11 Task 3, docs/features.md "Feature Store").

    --stage beta  [--start_date D --end_date D]  [--only_ids C0007850,...]

Reads customer_features_daily and product_features_daily (edp_<stage>_features, written by
feature_build.py) and sends them to the two feature groups edp-<stage>-customer-features and
edp-<stage>-product-features with PutRecord (online store; SageMaker writes the offline store).

- Only days after the last ingested day: a watermark per table in
  s3://<gold>/featurestore/_state/ingest.json, written after a successful default run
  (no dates, no --only_ids). Nothing new ends the job with "nothing new".
- Per id the rows are sent in feature_date order (repartition by id, sort by date): the online
  store keeps the record with the newest event_time, and an older one is ignored.
- D4: an id that has a row on day D-1 but none on day D gets DeleteRecord (SoftDelete) with
  event_time = the end of D, in order with that id's puts.
- A null feature is left out of the record (the SDK does the same for NaN).
- Throttling and 5xx are retried with a growing wait; any other error fails the job, which says
  which record. Progress is logged with a time; stop_spark runs on every path.
Nothing at import time touches Spark, AWS or Glue.
"""

import argparse
import faulthandler
import json
import sys
import time
from datetime import date, timedelta

from feature_build import (
    HANG_DUMP_SECONDS,
    TABLES,
    build_session,
    end_of_day,
    log,
    stop_spark,
)

ACCOUNT = "496744632397"
REGION = "us-east-1"
STATE_KEY = "featurestore/_state/ingest.json"
RETRIES = 6  # a throttled or failed call is tried this many times
FIRST_WAIT = 0.5  # seconds; doubled each try
RETRY_CODES = {"ThrottlingException", "ServiceUnavailable", "InternalFailure",
               "ProvisionedThroughputExceededException", "RequestTimeout"}
PARTITIONS = 16
# entity -> (feature table, id column, id type, feature columns with their type)
ENTITIES = {
    "customer": ("customer_features_daily", "customer_id", "String", (
        ("order_count_30d", "Integral"), ("avg_order_value_90d", "Fractional"),
        ("return_rate_90d", "Fractional"), ("days_since_last_order", "Integral"))),
    "product": ("product_features_daily", "product_id", "Integral", (
        ("product_return_rate_90d", "Fractional"),)),
}
assert {table for table, *_ in ENTITIES.values()} == set(TABLES)


class IngestError(Exception):
    """A record could not be sent."""


def group_name(stage, entity):
    return f"edp-{stage}-{entity}-features"


def parse_args(argv):
    parser = argparse.ArgumentParser()
    parser.add_argument("--stage", default="beta", choices=["beta", "gamma", "prod"])
    parser.add_argument("--start_date", default=None)
    parser.add_argument("--end_date", default=None)
    parser.add_argument("--only_ids", default=None)
    parser.add_argument("--gold_bucket", default=None)
    args, _ = parser.parse_known_args(argv)  # Glue adds its own arguments
    for name in ("start_date", "end_date"):
        value = getattr(args, name)
        if value is not None:
            setattr(args, name, date.fromisoformat(value))
    if args.start_date and args.end_date and args.start_date > args.end_date:
        raise ValueError("--start_date is after --end_date")
    args.only_ids = [i.strip() for i in args.only_ids.split(",") if i.strip()] \
        if args.only_ids else None
    args.gold_bucket = args.gold_bucket or f"edp-{args.stage}-gold-{ACCOUNT}"
    return args


def plan_range(start, end, watermark, first_day, latest_day):
    """(start, end) of the days to send, or None for "nothing new".

    Without --start_date: the day after the watermark (the table's first day when there is none).
    Without --end_date: the table's latest day."""
    if latest_day is None:
        return None
    start = start or ((watermark + timedelta(days=1)) if watermark else first_day)
    end = end or latest_day
    return (start, end) if start <= end else None


def new_watermark(old, end, explicit_dates):
    """The watermark after a run that sent days up to `end`. A default run moves it to `end`; a
    run with explicit dates only moves it forward, never back (a repair of old days)."""
    if explicit_dates and old is not None:
        return max(old, end)
    return end


# ---------- the records ----------


ISO_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"  # event_time is a String: 2026-10-07T03:59:59.999Z


def to_record(entity, row):
    """The FeatureValue list of a PutRecord: id, event_time, feature_date (both already strings,
    made in Spark with the session time zone UTC) and every feature that is not null."""
    _, id_column, _, columns = ENTITIES[entity]
    record = [
        {"FeatureName": id_column, "ValueAsString": str(row[id_column])},
        {"FeatureName": "event_time", "ValueAsString": row["event_time"]},
        {"FeatureName": "feature_date", "ValueAsString": row["feature_date"]},
    ]
    for name, kind in columns:
        value = row[name]
        if value is None:
            continue
        record.append({"FeatureName": name,
                       "ValueAsString": (str(int(value)) if kind == "Integral"
                                         else repr(float(value)))})
    return record


def delete_events(spark, table, id_column, start, end):
    """DataFrame of the D4 deletes: (id, feature_date, event_time) for every day D in start..end
    where an id has a row on D-1 and none on D. event_time is the end of D. Needs the table's
    rows from start-1 to end."""
    spark.sql(f"""
        SELECT {id_column} AS id, feature_date FROM {table}
        WHERE feature_date >= DATE '{start - timedelta(days=1)}' AND feature_date <= DATE '{end}'
    """).createOrReplaceTempView("i_rows")
    return spark.sql(f"""
        SELECT p.id, date_add(p.feature_date, 1) AS feature_date,
               {end_of_day('date_add(p.feature_date, 1)')} AS event_time
        FROM i_rows p
        LEFT ANTI JOIN i_rows c ON c.id = p.id AND c.feature_date = date_add(p.feature_date, 1)
        WHERE date_add(p.feature_date, 1) <= DATE '{end}'
    """)


# ---------- sending ----------


def send_with_retries(call, what, sleep=time.sleep):
    """call() with a growing wait on throttling and server errors; IngestError (naming `what`)
    on anything else or when the tries run out."""
    wait = FIRST_WAIT
    for attempt in range(1, RETRIES + 1):
        try:
            return call()
        except Exception as err:  # noqa: BLE001
            code = getattr(err, "response", {}).get("Error", {}).get("Code", type(err).__name__)
            if code in RETRY_CODES and attempt < RETRIES:
                sleep(wait)
                wait *= 2
                continue
            raise IngestError(f"{what}: {code}: {err}") from err


def send_partition(rows, entity, group, make_client):
    """Send one partition's actions in the order they come (sorted by id, then date). Yields one
    (puts, deletes) pair at the end; raises IngestError on the first record that fails."""
    client = make_client()
    puts = deletes = 0
    _, id_column, _, _ = ENTITIES[entity]
    for row in rows:
        what = f"{group} {row['id']} {row['feature_date']}"
        if row["action"] == "delete":
            send_with_retries(lambda r=row: client.delete_record(
                FeatureGroupName=group, RecordIdentifierValueAsString=str(r["id"]),
                EventTime=r["event_time"], DeletionMode="SoftDelete"), f"delete {what}")
            deletes += 1
        else:
            record = to_record(entity, {**row, id_column: row["id"]})
            send_with_retries(lambda rec=record: client.put_record(
                FeatureGroupName=group, Record=rec), f"put {what}")
            puts += 1
    yield puts, deletes


def make_runtime_client():
    import boto3
    from botocore.config import Config

    return boto3.client("sagemaker-featurestore-runtime", region_name=REGION,
                        config=Config(retries={"max_attempts": 5, "mode": "adaptive"}))


def order_for_sending(df):
    """All rows of an id in one partition, each partition sorted by id and date: the online store
    keeps the newest event_time, so an id's rows must go oldest first."""
    return df.repartition(PARTITIONS, "id").sortWithinPartitions("id", "feature_date")


def blank_id_rows(spark, full, id_column, start, end):
    """Rows of start..end with a null or blank id: they are not sent (the second guard)."""
    return spark.sql(
        f"SELECT count(*) FROM {full} WHERE feature_date >= DATE '{start}' "
        f"AND feature_date <= DATE '{end}' AND ({id_column} IS NULL "
        f"OR trim(cast({id_column} AS string)) = '')").first()[0]


def actions(spark, features, entity, start, end, only_ids):
    """DataFrame of everything to send for one table: puts (the rows of start..end) and deletes
    (D4), with id, action, feature_date, event_time and the features, sorted per id."""
    table, id_column, _, columns = ENTITIES[entity]
    full = f"{features}.{table}"
    names = [name for name, _ in columns]
    listed = ", ".join("'" + i.replace("'", "''") + "'" for i in only_ids or [])
    puts = spark.sql(
        f"SELECT {id_column} AS id, 'put' AS action, feature_date, event_time, "
        f"{', '.join(names)} FROM {full} WHERE feature_date >= DATE '{start}' "
        f"AND feature_date <= DATE '{end}'")
    deletes = delete_events(spark, full, id_column, start, end).selectExpr(
        "id", "'delete' AS action", "feature_date", "event_time",
        *[f"cast(NULL AS double) AS {n}" for n in names])
    both = puts.unionByName(deletes)
    both = both.where("id IS NOT NULL AND trim(cast(id AS string)) <> ''")  # second guard
    if only_ids:
        both = both.where(f"cast(id AS string) IN ({listed})")
    return both.selectExpr(
        "id", "action", "cast(feature_date AS string) AS feature_date",
        f"date_format(event_time, \"{ISO_FORMAT}\") AS event_time", *names)


# ---------- state ----------


def read_state(s3, bucket):
    try:
        body = s3.get_object(Bucket=bucket, Key=STATE_KEY)["Body"].read()
    except s3.exceptions.NoSuchKey:
        return {}
    return json.loads(body)


def write_state(s3, bucket, state):
    s3.put_object(Bucket=bucket, Key=STATE_KEY, ContentType="application/json",
                  Body=json.dumps(state, sort_keys=True, indent=1).encode())


# ---------- the job ----------


def ingest_table(spark, features, entity, args, state, make_client=None):
    """Send one table. Returns the new watermark (a date) or None when nothing was sent."""
    table = ENTITIES[entity][0]
    make_client = make_client or make_runtime_client
    span = spark.sql(f"SELECT min(feature_date), max(feature_date) FROM {features}.{table}").first()
    old = date.fromisoformat(state[entity]) if state.get(entity) else None
    plan = plan_range(args.start_date, args.end_date, old, span[0], span[1])
    if plan is None:
        log(f"{entity}: nothing new (watermark {old}, latest day {span[1]})")
        return None
    start, end = plan
    log(f"{entity}: sending {start}..{end}" + (f" only ids {args.only_ids}" if args.only_ids
                                                else ""))
    df = actions(spark, features, entity, start, end, args.only_ids)
    group = group_name(args.stage, entity)
    skipped = blank_id_rows(spark, f"{features}.{table}", ENTITIES[entity][1], start, end)
    if skipped:
        log(f"{entity}: skipping {skipped} row(s) with a blank or null id "
            "(Feature Store refuses it)")
    ordered = order_for_sending(df)

    def run(rows, entity=entity, group=group):
        return send_partition((r.asDict() for r in rows), entity, group, make_client)

    counts = ordered.rdd.mapPartitions(run).collect()
    puts, deletes = sum(c[0] for c in counts), sum(c[1] for c in counts)
    log(f"{entity}: {puts} put, {deletes} delete (SoftDelete) sent to {group}")
    return end


def run(args):
    import boto3

    spark = build_session(args.gold_bucket)
    try:
        s3 = boto3.client("s3", region_name=REGION)
        features = f"glue.edp_{args.stage}_features"
        state = read_state(s3, args.gold_bucket)
        log(f"state: {state or 'none yet'}")
        explicit = args.start_date is not None or args.end_date is not None
        moved = {}
        for entity in ENTITIES:
            end = ingest_table(spark, features, entity, args, state)
            if end is not None:
                old = date.fromisoformat(state[entity]) if state.get(entity) else None
                moved[entity] = new_watermark(old, end, explicit).isoformat()
        if args.only_ids:
            log("--only_ids: the watermark is not moved")
        elif moved:
            write_state(s3, args.gold_bucket, {**state, **moved})
            log(f"watermark written: {moved}")
        else:
            log("nothing new")
        # after a successful run (also "nothing new"): a description on every feature
        import feature_docs

        feature_docs.apply_feature_metadata(
            boto3.client("sagemaker", region_name=REGION),
            {entity: group_name(args.stage, entity) for entity in ENTITIES},
            feature_docs.load(), log=log)
    except BaseException as err:  # the message first, then the clean stop, then raise
        log(f"FAILED: {type(err).__name__}: {err}")
        raise
    finally:
        faulthandler.cancel_dump_traceback_later()
        stop_spark(spark)


def main(argv=None):
    try:  # stderr is a real file on Glue; under a test runner it may not be
        faulthandler.dump_traceback_later(HANG_DUMP_SECONDS, repeat=True, file=sys.stderr)
    except (AttributeError, ValueError, OSError):
        pass
    try:
        run(parse_args(sys.argv[1:] if argv is None else argv))
    finally:
        faulthandler.cancel_dump_traceback_later()


if __name__ == "__main__":
    main()
