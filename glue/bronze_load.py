"""Landing -> Bronze: one generic Glue job, driven by one config per source."""
import json
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import boto3
from boto3.dynamodb.types import TypeDeserializer
from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession, functions as F

# --- piece 1: setup -------------------------------------------------------
args = getResolvedOptions(sys.argv, ["source", "landing_bucket", "bronze_bucket"])
SCHEDULED_AT = getResolvedOptions(sys.argv, ["scheduled_at"])["scheduled_at"] if "--scheduled_at" in sys.argv else None
# beta | gamma | prod. Optional, so runs that do not pass it (today's beta runs) keep working.
STAGE = getResolvedOptions(sys.argv, ["stage"])["stage"] if "--stage" in sys.argv else "beta"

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
        return spark.read.parquet(*files).withColumn("_file", F.input_file_name())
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


def append_to_bronze(df, table):
    full = f"{DB}.{table}"
    if not table_exists(table):
        df.writeTo(full).using("iceberg").create()
        return
    have = set(spark.table(full).columns)
    for field in df.schema:
        if field.name not in have:
            spark.sql(f"ALTER TABLE {full} ADD COLUMN `{field.name}` {field.dataType.simpleString()}")
    target = spark.table(full).schema
    df = df.select([F.col(f.name).cast(f.dataType) if f.name in df.columns
                    else F.lit(None).cast(f.dataType).alias(f.name) for f in target])
    df.writeTo(full).append()


def record_history(df, source, table, inp, batch_id, now):
    (df.groupBy("_file").count()
       .select(F.lit(source).alias("source"), F.lit(table).alias("table_name"),
               F.lit(inp["system"]).alias("input_system"), F.col("_file").alias("file_path"),
               F.lit(batch_id).alias("batch_id"), F.col("count").alias("row_count"),
               F.lit(now).alias("loaded_at"))
       .writeTo(HISTORY).append())


# --- piece 7: run it ------------------------------------------------------
def main():
    config = load_config(args["source"])
    ensure_history()
    now = datetime.now(timezone.utc)
    batch_id = f"{config['source']}-{now:%Y%m%dT%H%M%SZ}"
    files_total = rows_total = 0
    for t in config["tables"]:
        for inp in t["inputs"]:
            files = new_files(inp)
            if not files:
                print(f"{t['table']} / {inp['system']}: no new files")
                continue
            df = add_standard_columns(read_files(inp, files), inp, files, batch_id, now).cache()
            append_to_bronze(df, t["table"])
            record_history(df, config["source"], t["table"], inp, batch_id, now)
            n = df.count(); files_total += len(files); rows_total += n
            print(f"{t['table']} / {inp['system']}: {len(files)} files, {n} rows loaded")
            df.unpersist()
    record_run(config, batch_id, now, files_total, rows_total)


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
