"""Landing -> Bronze: one generic Glue job, driven by one config per source."""
import hashlib
import json
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import boto3
import bronze_dq  # shipped to the job with --extra-py-files
import dq_alerts  # shipped the same way
import iceberg_maintenance  # shipped the same way
from awsglue.utils import getResolvedOptions
from boto3.dynamodb.types import TypeDeserializer
from botocore.exceptions import ClientError
from pyspark.sql import SparkSession, functions as F

# --- piece 1: setup -------------------------------------------------------
args = getResolvedOptions(sys.argv, ["source", "landing_bucket", "bronze_bucket"])
SCHEDULED_AT = getResolvedOptions(sys.argv, ["scheduled_at"])["scheduled_at"] if "--scheduled_at" in sys.argv else None
# beta | gamma | prod. Optional, so runs that do not pass it (today's beta runs) keep working.
STAGE = getResolvedOptions(sys.argv, ["stage"])["stage"] if "--stage" in sys.argv else "beta"
# true | false (CDK: true in beta only): whether the DQ metric is sent. Optional, like --stage.
DQ_METRICS = (getResolvedOptions(sys.argv, ["dq_metrics"])["dq_metrics"] == "true"
              if "--dq_metrics" in sys.argv else STAGE == "beta")

spark = (SparkSession.builder
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.glue", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.glue.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
    .config("spark.sql.catalog.glue.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .config("spark.sql.catalog.glue.warehouse", f"s3://{args['bronze_bucket']}/warehouse/")
    .getOrCreate())

S3 = boto3.client("s3")
DB = f"glue.edp_{STAGE}_bronze"


# --- piece 2: read the config ---------------------------------------------
def load_config(source):
    key = f"_jobs/config/sources/{source}.json"
    obj = S3.get_object(Bucket=args["bronze_bucket"], Key=key)
    return json.loads(obj["Body"].read())


# --- piece 3: find the new files ------------------------------------------
HISTORY = f"{DB}._load_history"
RUNS = f"{DB}._load_runs"
WANTED = {"parquet": ".parquet", "jsonl": ".jsonl", "ddb_export": ".json.gz"}


def ensure_history():
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {HISTORY} (
        source string, table_name string, input_system string, file_path string,
        batch_id string, row_count bigint, loaded_at timestamp) USING iceberg""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {RUNS} (
        source string, batch_id string, scheduled_at timestamp, started_at timestamp, finished_at timestamp,
        files_loaded bigint, rows_loaded bigint, sla_minutes int, on_time boolean) USING iceberg""")


def list_files(inp):
    bucket = args["landing_bucket"]
    paths = []
    for page in S3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=inp["path"]):
        for item in page.get("Contents", []):
            if item["Key"].endswith(WANTED[inp["format"]]):
                paths.append(f"s3://{bucket}/{item['Key']}")
    return paths


def new_files(inp):
    listed = list_files(inp)
    loaded = {row.file_path for row in spark.table(HISTORY)
              .where(F.col("input_system") == inp["system"]).select("file_path").collect()}
    return [p for p in listed if p not in loaded]


# --- piece 4: open the new files ------------------------------------------
def _plain(value):
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    return str(value)


def export_line_to_json(line, file_path):
    unwrapper = TypeDeserializer()
    item = json.loads(line)["Item"]
    row = {name: unwrapper.deserialize(value) for name, value in item.items()}
    row["_file"] = file_path
    return json.dumps(row, default=_plain)


def read_files(inp, files):
    if inp["format"] == "parquet":
        # mergeSchema: DMS full-load files have no _dms_change_seq, CDC files do. Without it
        # Spark takes the columns of one file and silently drops the others'.
        return (spark.read.option("mergeSchema", "true").parquet(*files)
                .withColumn("_file", F.input_file_name()))
    if inp["format"] == "jsonl":
        return spark.read.json(files).withColumn("_file", F.input_file_name())
    lines = spark.read.text(files).withColumn("_file", F.input_file_name())
    return spark.read.json(lines.rdd.map(lambda r: export_line_to_json(r.value, r._file)))


# --- piece 5: the standard columns ----------------------------------------
def export_time(file_path):
    bucket = args["landing_bucket"]
    folder = file_path.split(f"s3://{bucket}/")[1].split("/data/")[0]
    summary = S3.get_object(Bucket=bucket, Key=f"{folder}/manifest-summary.json")["Body"].read()
    return json.loads(summary)["exportTime"]


def add_standard_columns(df, inp, files, batch_id, now):
    if "op_column" in inp:
        df = df.withColumn("_op", F.col(inp["op_column"])).drop(inp["op_column"])
    else:
        df = df.withColumn("_op", F.lit(inp["op_value"]))

    if "change_ts_column" in inp:
        df = df.withColumn("_change_ts", F.col(inp["change_ts_column"]).cast("timestamp"))
        if inp["change_ts_column"] != "_change_ts":
            df = df.drop(inp["change_ts_column"])
    else:
        df = df.withColumn("_change_ts", F.lit(export_time(files[0])).cast("timestamp"))

    seq = inp.get("seq_column")
    if seq:
        df = df.withColumn("_seq", F.col(seq).cast("string") if seq in df.columns else F.lit(None).cast("string"))
        if seq in df.columns:
            df = df.drop(seq)

    return (df.withColumn("_source_system", F.lit(inp["system"]))
              .withColumn("_ingested_at", F.lit(now))
              .withColumn("_batch_id", F.lit(batch_id)))


# --- piece 6: write Bronze, then _load_history ----------------------------
def table_exists(table):
    return spark.sql(f"SHOW TABLES IN {DB} LIKE '{table}'").count() > 0


FILES_PROPERTY = "edp.files"  # snapshot summary key: the landing files an append wrote


def file_tags(files):
    """Short stable ids of landing files (a summary value stays small even for many files)."""
    return sorted(hashlib.sha1(f.encode()).hexdigest()[:12] for f in files)


def landing_files(df):
    return [row["_file"] for row in df.select("_file").distinct().collect()]


def files_already_in_bronze(df, table):
    """Landing files of df that an earlier append already wrote to this Bronze table.

    Crash window: a run that died after the append but before _load_history leaves the rows in
    Bronze and the file unrecorded, so the next run would append it again. Each append stores its
    files' tags in its snapshot summary (append_to_bronze), and one append is one atomic commit.
    Row-level DELETE ... WHERE _file = ... and even a SELECT of _file cannot be used here: Iceberg
    reserves the metadata column _file and Bronze has a data column of that name ("multiple fields
    for name _file"). In a normal run nothing is found."""
    if not table_exists(table):
        return set()
    files = landing_files(df)
    rows = spark.sql(
        f"SELECT summary['{FILES_PROPERTY}'] AS tags FROM {DB}.{table}.snapshots "
        f"WHERE summary['{FILES_PROPERTY}'] IS NOT NULL").collect()
    written = {tag for row in rows for tag in row["tags"].split(",")}
    return {f for f in files if file_tags([f])[0] in written}


def append_to_bronze(df, table):
    full = f"{DB}.{table}"
    tags = ",".join(file_tags(landing_files(df)))
    if not table_exists(table):
        (df.writeTo(full).using("iceberg")
           .option(f"snapshot-property.{FILES_PROPERTY}", tags).create())
        return
    have = set(spark.table(full).columns)
    for field in df.schema:
        if field.name not in have:
            spark.sql(f"ALTER TABLE {full} ADD COLUMN `{field.name}` {field.dataType.simpleString()}")
    target = spark.table(full).schema
    df = df.select([F.col(f.name).cast(f.dataType) if f.name in df.columns
                    else F.lit(None).cast(f.dataType).alias(f.name) for f in target])
    df.writeTo(full).option(f"snapshot-property.{FILES_PROPERTY}", tags).append()


def record_history(df, source, table, inp, batch_id, now):
    (df.groupBy("_file").count()
       .select(F.lit(source).alias("source"), F.lit(table).alias("table_name"),
               F.lit(inp["system"]).alias("input_system"), F.col("_file").alias("file_path"),
               F.lit(batch_id).alias("batch_id"), F.col("count").alias("row_count"),
               F.lit(now).alias("loaded_at"))
       .writeTo(HISTORY).append())


# --- piece 7: data quality, before anything is written ---------------------
DQ_RESULTS = f"{DB}._dq_results"
DQ_DDL = ("run_ts timestamp, stage string, layer string, source string, `table` string, "
          "batch_id string, rule string, level string, outcome string, detail string")


def read_config(key, optional=False):
    try:
        obj = S3.get_object(Bucket=args["bronze_bucket"], Key=f"_jobs/config/{key}")
    except ClientError as err:
        if optional and err.response["Error"]["Code"] == "NoSuchKey":
            return None
        raise
    return json.loads(obj["Body"].read())


def check_freshness(config, defaults, now):
    """Measured against earlier loads only: this run has written nothing yet."""
    source = config["source"]
    settings = bronze_dq.settings_for(config, defaults)
    loads = (spark.table(HISTORY).where(F.col("source") == source)
             .groupBy("source").agg(F.max("loaded_at").alias("loaded_at")).collect())
    hours, passed = bronze_dq.freshness(loads, source, now, settings["freshness_hours"])
    detail = "no earlier load" if hours is None else f"last load {hours:.1f} h ago"
    return (f"Freshness <= {settings['freshness_hours']}h", settings["freshness_level"],
            bronze_dq.PASSED if passed else bronze_dq.FAILED, detail)


def file_columns(inp, files, raw, keys, expected):
    """{file: which of the expected columns it has}.

    Parquet: each file's footer. One read of all files takes its columns from a single file and
    reads the others' missing ones as NULL, so they have to be looked at one by one.
    JSON (raw is the frame read from the files): a column is there if some record has a value.
    Stream deletes carry only the keys, so other columns are judged on the other records.
    """
    if inp["format"] not in bronze_dq.SPARSE_FORMATS:
        return {f: set(spark.read.parquet(f).columns) for f in files}
    op = inp.get("op_column")
    live = F.coalesce(F.col(op) != "D", F.lit(True)) if op in raw.columns else F.lit(True)
    have = [c for c in expected if c in raw.columns]
    counts = [F.count(F.when(F.lit(True) if c in keys else live, F.col(f"`{c}`"))).alias(c)
              for c in have]
    counts.append(F.count(F.when(live, F.lit(1))).alias("_live"))
    out = {}
    for row in raw.groupBy("_file").agg(*counts).collect():
        out[row["_file"]] = {c for c in expected
                             if (c in have and row[c] > 0) or (c not in keys and row["_live"] == 0)}
    return out


def check_columns(config, defaults, table, inputs, missing=None):
    """Rule 6 for one table, file by file. inputs: [(inp, files, raw or None)].
    missing, if given, collects (table, file, rule, reason) for the quarantine."""
    silver = read_config(f"silver/{table}.json", optional=True)
    keys = next(t["keys"] for t in config["tables"] if t["table"] == table)
    checked = []
    for inp, files, raw in inputs:
        expected = bronze_dq.expected_columns(
            config, table, inp, defaults=defaults, silver_config=silver)
        if expected:
            found = file_columns(inp, files, raw, keys, expected)
            checked += [(name, expected, present) for name, present in found.items()]
    if missing is not None:
        missing.extend((table, *gap) for gap in bronze_dq.missing_columns(checked))
    return bronze_dq.column_results(checked)


def check_table(config, defaults, table, loaded):
    """Rule 7 on all of this run's new rows for one table. loaded: [(inp, df)]."""
    ruleset, levels = bronze_dq.rules_for(config, table, defaults=defaults)
    # Only rows are counted, so one constant column: the inputs' schemas need not match.
    frames = [df.select(F.lit(1).alias("row")) for _, df in loaded]
    batch = frames[0]
    for frame in frames[1:]:
        batch = batch.union(frame)
    results = bronze_dq.evaluate(batch, ruleset, f"{config['source']}_{table}")
    return bronze_dq.judge(results, levels)


def write_dq_results(source, batch_id, now, results):
    """results: [(table, rule, level, outcome, detail)]."""
    spark.sql(f"CREATE TABLE IF NOT EXISTS {DQ_RESULTS} ({DQ_DDL}) USING iceberg")
    rows = [(now, STAGE, "bronze", source, table, batch_id, rule, level, outcome, detail)
            for table, rule, level, outcome, detail in results]
    spark.createDataFrame(rows, DQ_DDL).writeTo(DQ_RESULTS).append()


def quarantine_files(source, batch_id, offenders, now):
    """Copy the offending files and a _reason.json to _quarantine/ in the landing bucket.

    The originals stay where they are: the next run reads them again and fails again, so the
    source stays stopped until someone fixes it (CDC order matters). Best effort, because the
    run fails either way and its own error must be the one reported.
    """
    bucket = args["landing_bucket"]
    for name in dict.fromkeys(name for name, _, _ in offenders):
        try:
            source_bucket, key = bronze_dq.split_s3(name)
            S3.copy_object(Bucket=bucket,
                           Key=bronze_dq.quarantine_key(source, batch_id, name),
                           CopySource={"Bucket": source_bucket, "Key": key})
        except Exception as err:
            print(f"quarantine copy failed for {name}: {err}")
    key = bronze_dq.quarantine_prefix(source, batch_id) + "_reason.json"
    try:
        body = json.dumps(bronze_dq.reason_records(source, batch_id, offenders, now), indent=2)
        S3.put_object(Bucket=bucket, Key=key, Body=body.encode())
        print(f"quarantined: s3://{bucket}/{key}")
    except Exception as err:
        print(f"quarantine reason not written: {err}")


def critical(results):
    return [r for r in results if r[2] == bronze_dq.CRITICAL and r[3] != bronze_dq.PASSED]


def run_checks(config, batch_id, now, pending):
    """Check freshness, then every file's columns, then (if those pass) every table's rows.
    Record all results, then raise if any critical rule failed.

    pending: {table: [(inp, files, raw or None)]}. Returns {table: [(inp, df)]} ready to append.
    """
    defaults = read_config("dq/bronze.json")
    results = []  # (table, rule, level, outcome, detail)
    new = {}
    missing = []  # (table, file, rule, reason) from rule 6
    try:
        results.append((None, *check_freshness(config, defaults, now)))
        for table, inputs in pending.items():
            results += [(table, *r) for r in
                        check_columns(config, defaults, table, inputs, missing)]
        if not critical(results):  # a file without its columns cannot be read as expected
            for table, inputs in pending.items():
                for inp, files, raw in inputs:
                    raw = read_files(inp, files) if raw is None else raw
                    df = add_standard_columns(raw, inp, files, batch_id, now).cache()
                    new.setdefault(table, []).append((inp, df))
                systems = ", ".join(inp["system"] for inp, _, _ in inputs)
                for rule, level, outcome, reason in check_table(config, defaults, table,
                                                                new[table]):
                    detail = f"{systems}: {reason}" if reason else systems
                    results.append((table, rule, level, outcome, detail))
    finally:
        if results:  # kept even when a check or the run fails
            write_dq_results(config["source"], batch_id, now, results)
            if DQ_METRICS:
                dq_alerts.publish("bronze",
                                  *dq_alerts.count_issues((r[2], r[3]) for r in results))
    for table, rule, level, outcome, detail in results:
        if outcome != bronze_dq.PASSED:
            word = "WARNING" if level == bronze_dq.WARNING else "CRITICAL"
            print(f"DQ {word} {config['source']}.{table or '*'}: {rule} -> {outcome} ({detail})")
    failed = [f"{t}: {rule} ({detail})" for t, rule, _, _, detail in critical(results)]
    if failed:
        table_files = {t: [name for _, files, _ in inputs for name in files]
                       for t, inputs in pending.items()}
        offenders = bronze_dq.offending_files(results, table_files, missing)
        if offenders:
            quarantine_files(config["source"], batch_id, offenders, now)
        raise bronze_dq.DataQualityError(
            f"{config['source']} batch {batch_id} not loaded: " + "; ".join(failed))
    return new


# --- piece 8: run it ------------------------------------------------------
def main():
    config = load_config(args["source"])
    ensure_history()
    now = datetime.now(timezone.utc)
    batch_id = f"{config['source']}-{now:%Y%m%dT%H%M%SZ}"
    pending = {}  # table -> [(inp, files, raw)]
    files_total = rows_total = 0
    for t in config["tables"]:
        for inp in t["inputs"]:
            files = new_files(inp)
            if not files:
                print(f"{t['table']} / {inp['system']}: no new files")
                continue
            # JSON is read here because its columns are checked from the rows themselves.
            sparse = inp["format"] in bronze_dq.SPARSE_FORMATS
            raw = read_files(inp, files).cache() if sparse else None
            pending.setdefault(t["table"], []).append((inp, files, raw))
            files_total += len(files)

    new = run_checks(config, batch_id, now, pending)  # raises before the first append

    for table, loaded in new.items():
        for inp, df in loaded:
            rows_total += load_one(df, config["source"], table, inp, batch_id, now)
    record_run(config, batch_id, now, files_total, rows_total)
    for table in new:  # last step: expire old snapshots of the tables just written; never fails
        iceberg_maintenance.expire_snapshots(spark, f"{DB}.{table}")


def load_one(df, source, table, inp, batch_id, now):
    """check what is already in Bronze, append the rest, then _load_history (so a rerun is safe)."""
    present = files_already_in_bronze(df, table)
    todo = df.where(~F.col("_file").isin(*present)) if present else df
    if present:
        print(f"{table} / {inp['system']}: {len(present)} file(s) already in Bronze "
              f"(crash after the append), recording them without appending again")
    if not (present and todo.isEmpty()):
        append_to_bronze(todo, table)
    record_history(df, source, table, inp, batch_id, now)
    n = df.count()
    print(f"{table} / {inp['system']}: {n} rows loaded")
    df.unpersist()
    return n


def record_run(config, batch_id, started, files_total, rows_total):
    finished = datetime.now(timezone.utc)
    scheduled = datetime.fromisoformat(SCHEDULED_AT) if SCHEDULED_AT else started
    scheduled = scheduled if scheduled.tzinfo else scheduled.replace(tzinfo=timezone.utc)
    sla = int(config.get("sla_minutes", 120))
    deadline = scheduled + timedelta(minutes=sla)
    on_time = finished <= deadline
    spark.createDataFrame([(config["source"], batch_id, scheduled, started, finished, files_total, rows_total, sla, on_time)],
        "source string, batch_id string, scheduled_at timestamp, started_at timestamp, finished_at timestamp, "
        "files_loaded long, rows_loaded long, sla_minutes int, on_time boolean").writeTo(RUNS).append()
    print(f"SLA {config['source']}: finished {finished:%H:%M:%S}, deadline {deadline:%H:%M:%S} UTC -> {'ON TIME' if on_time else 'LATE'}")


if __name__ == "__main__":
    main()
