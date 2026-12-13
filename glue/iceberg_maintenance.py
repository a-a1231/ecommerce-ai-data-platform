"""Iceberg housekeeping: shared by the Bronze and Silver jobs (shipped with --extra-py-files), and
the script of the edp-<stage>-maintenance Glue job (compaction, scheduled daily by Airflow).

    --stage beta [--full true] [--recent_days 7] [--only edp_beta_silver.orders]

Compaction: rewrite_data_files with a sort order (strategy sort), files of about 128 MB, only the
partitions of the last `recent_days` days (default 7), or the whole table with --full true (a
one-time run). The tables, their sort orders and their date columns are in
config/maintenance/tables.json (uploaded next to the scripts). A file group needs at least
`min_input_files` small files, so a partition that holds one file is left as it is: files of
different partitions are never merged.
Then expire_snapshots on the same tables.

One-time repartition (--evolve true, only for a table whose config entry has "evolve", today the
perf copy of orders): Iceberg partition evolution (days(order_ts) -> months(order_ts), a metadata
change) and then a full rewrite of every file into the new layout. Over-partitioning is the problem
compaction cannot fix, because files of different partitions are never merged.

expire_snapshots runs Iceberg's own procedure on the table the job just wrote: it only deletes
snapshots older than 7 days (always keeping the last 5) and the files only they used. It runs in the
job's own Spark session, so it costs nothing extra (no Glue table optimizers, which are billed per
hour). It must never fail a load, so any error is logged as a warning.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime, timedelta

KEEP_DAYS = 7
RETAIN_LAST = 5
RECENT_DAYS = 7
TARGET_FILE_MB = 128
MIN_INPUT_FILES = 2
ACCOUNT = "496744632397"


def cutoff_sql(days: int = KEEP_DAYS) -> str:
    """The procedure takes a timestamp literal, not an expression: compute the cutoff first.
    It is formatted and read back in the same session time zone, so the zone does not matter."""
    return (
        "SELECT date_format("
        f"current_timestamp() - INTERVAL {int(days)} DAYS, 'yyyy-MM-dd HH:mm:ss')"
    )


def expire_sql(table: str, cutoff: str, retain_last: int = RETAIN_LAST) -> str:
    """table is catalog.database.table, e.g. glue.edp_beta_silver.orders."""
    catalog, _, name = table.partition(".")
    return (
        f"CALL {catalog}.system.expire_snapshots("
        f"table => '{name}', older_than => TIMESTAMP '{cutoff}', retain_last => {int(retain_last)})"
    )


def expire_snapshots(spark, table: str, *, days: int = KEEP_DAYS, retain_last: int = RETAIN_LAST):
    """Expire old snapshots of one table; returns the procedure's counts, or None on an error."""
    try:
        cutoff = spark.sql(cutoff_sql(days)).collect()[0][0]
        row = spark.sql(expire_sql(table, cutoff, retain_last)).collect()[0].asDict()
    except Exception as err:  # noqa: BLE001 - housekeeping must never fail the load
        print(f"WARNING expire_snapshots {table}: skipped, {type(err).__name__}: {err}")
        return None
    print(
        f"expire_snapshots {table}: older than {days} days, keep last {retain_last}: "
        f"{row.get('deleted_data_files_count', 0)} data files, "
        f"{row.get('deleted_manifest_files_count', 0)} manifests, "
        f"{row.get('deleted_manifest_lists_count', 0)} manifest lists deleted"
    )
    return row


# --- compaction -------------------------------------------------------------------------------
def parse_config(text: str, stage: str) -> dict:
    """Read config/maintenance/tables.json for one stage: {stage} in a table name becomes the
    stage, and a table with "stages" is kept only for those stages."""
    cfg = json.loads(text)
    tables = []
    for entry in cfg["tables"]:
        for need in ("table", "sort_order"):
            if need not in entry:
                raise ValueError(f"maintenance config entry is missing '{need}': {entry}")
        if stage not in entry.get("stages", [stage]):
            continue
        tables.append({**entry, "table": entry["table"].format(stage=stage)})
    cfg["tables"] = tables
    cfg.setdefault("recent_days", RECENT_DAYS)
    cfg.setdefault("target_file_mb", TARGET_FILE_MB)
    cfg.setdefault("min_input_files", MIN_INPUT_FILES)
    cfg.setdefault("keep_days", KEEP_DAYS)
    return cfg


def select_tables(cfg: dict, only: list[str] | None = None) -> list[dict]:
    """The tables to compact. Nothing named: the ones marked "daily". Named: those, which must be
    in the config (a typo must not touch another table)."""
    if not only:
        return [t for t in cfg["tables"] if t.get("daily")]
    known = {t["table"]: t for t in cfg["tables"]}
    unknown = sorted(set(only) - set(known))
    if unknown:
        raise ValueError(f"not in the maintenance config: {unknown}; known: {sorted(known)}")
    return [known[name] for name in only]


def recent_start(days: int, now: datetime | None = None) -> str:
    """Midnight UTC, `days` days back (the days count today as one): 'yyyy-MM-dd 00:00:00'."""
    now = now or datetime.now(UTC)
    return (now.date() - timedelta(days=int(days) - 1)).strftime("%Y-%m-%d 00:00:00")


def rewrite_sql(table: str, entry: dict, cfg: dict, *, full: bool = False,
                recent_days: int | None = None, now: datetime | None = None,
                options: dict | None = None) -> str:
    """table is catalog.database.table. A recent run adds a `where` on the date column; a full
    run, or a table without a date column, rewrites every partition. `options` are more
    rewrite_data_files options (strings), e.g. rewrite-all and output-spec-id."""
    catalog, _, name = table.partition(".")
    target = int(cfg["target_file_mb"]) * 1024 * 1024
    args = [
        f"table => '{name}'",
        "strategy => 'sort'",
        f"sort_order => '{entry['sort_order']}'",
    ]
    column = entry.get("date_column")
    if not full and column:
        start = recent_start(recent_days or cfg["recent_days"], now)
        args.append(f"where => '{column} >= TIMESTAMP \"{start}\"'")
    pairs = {
        "target-file-size-bytes": str(target),
        "min-input-files": str(int(cfg["min_input_files"])),
        "partial-progress.enabled": "true",
        **(options or {}),
    }
    args.append("options => map(" + ", ".join(f"'{k}', '{v}'" for k, v in pairs.items()) + ")")
    return f"CALL {catalog}.system.rewrite_data_files({', '.join(args)})"


def file_stats_sql(table: str) -> str:
    return (f"SELECT count(*) AS files, coalesce(sum(file_size_in_bytes), 0) AS bytes "
            f"FROM {table}.files")


def file_stats(spark, table: str) -> dict:
    row = spark.sql(file_stats_sql(table)).collect()[0]
    files, size = int(row["files"]), int(row["bytes"])
    stats = {"files": files, "avg_mb": round(size / files / 1024 / 1024, 3) if files else 0.0,
             "total_mb": round(size / 1024 / 1024, 1)}
    try:
        count = spark.sql(f"SELECT count(*) FROM {table}.partitions").collect()[0][0]
        stats["partitions"] = int(count)
    except Exception as err:  # noqa: BLE001 - a report line, never worth failing the run
        print(f"partitions of {table} not counted: {type(err).__name__}")
    return stats


def evolve_sql(table: str, change: dict) -> str:
    """Partition evolution: replace one partition field with another (metadata only)."""
    return (f"ALTER TABLE {table} REPLACE PARTITION FIELD {change['from']} "
            f"WITH {change['to']}")


def evolve_partitioning(spark, table: str, change: dict) -> bool:
    """Run the evolution; False if the table no longer has the old field (already evolved)."""
    try:
        spark.sql(evolve_sql(table, change))
    except Exception as err:  # noqa: BLE001
        if "Cannot find partition field" in str(err) or "not found" in str(err).lower():
            print(f"{table}: no {change['from']} partition field, already evolved?")
            return False
        raise
    print(f"{table}: partitioning {change['from']} -> {change['to']}")
    return True


def current_spec_id(spark, table: str) -> int | None:
    """The table's current partition spec id (rewrite writes with it), via Iceberg's Java API."""
    try:
        jtable = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
            spark._jsparkSession, table)
        return int(jtable.spec().specId())
    except Exception as err:  # noqa: BLE001
        print(f"spec id of {table} not read: {type(err).__name__}: {err}")
        return None


def check_rewrite(table: str, row: dict) -> None:
    """partial-progress lets a run end "successfully" with groups that failed; that must fail the
    job, or a daily run could do nothing for weeks unnoticed."""
    failed = int(row.get("failed_data_files_count") or 0)
    if failed:
        raise RuntimeError(f"{table}: {failed} data files failed to rewrite")


def compact_table(spark, catalog: str, entry: dict, cfg: dict, *, full=False, recent_days=None,
                  evolve=False):
    """Compact and expire one table; returns a dict with the file counts before and after.
    evolve=True (needs the entry's "evolve"): change the partitioning first, then rewrite every
    file (a full run, `rewrite-all`, into the table's current partition spec)."""
    table = f"{catalog}.{entry['table']}"
    before = file_stats(spark, table)
    options = None
    if evolve:
        if "evolve" not in entry:
            raise ValueError(f"{entry['table']} has no 'evolve' in the maintenance config")
        evolve_partitioning(spark, table, entry["evolve"])
        full = True
        options = {"rewrite-all": "true"}
        spec_id = current_spec_id(spark, table)
        if spec_id is not None:
            options["output-spec-id"] = str(spec_id)
    sql = rewrite_sql(table, entry, cfg, full=full, recent_days=recent_days, options=options)
    print(f"compact {table}: {sql}")
    row = spark.sql(sql).collect()[0].asDict()
    after = file_stats(spark, table)
    check_rewrite(table, row)
    expire_snapshots(spark, table, days=int(cfg["keep_days"]))
    summary = {"table": table, "full": bool(full), "evolved": bool(evolve), "rewritten": row,
               "before": before, "after": after}
    print("compaction result " + json.dumps(summary, default=str))
    return summary


def parse_args(argv):
    parser = argparse.ArgumentParser()
    parser.add_argument("--stage", default="beta", choices=["beta", "gamma", "prod"])
    parser.add_argument("--silver_bucket", default=None)
    parser.add_argument("--config", default=None, help="s3://... or a local path")
    parser.add_argument("--full", default="false", choices=["true", "false"])
    parser.add_argument("--evolve", default="false", choices=["true", "false"],
                        help="one-time: change the partitioning, then rewrite everything")
    parser.add_argument("--recent_days", type=int, default=None)
    parser.add_argument("--only", default="", help="comma-separated tables from the config")
    args, _ = parser.parse_known_args(argv)  # Glue adds its own arguments
    args.full = args.full == "true"
    args.evolve = args.evolve == "true"
    args.silver_bucket = args.silver_bucket or f"edp-{args.stage}-silver-{ACCOUNT}"
    args.config = args.config or (
        f"s3://{args.silver_bucket}/_jobs/config/maintenance/tables.json")
    args.only = [t.strip() for t in args.only.split(",") if t.strip()]
    if args.recent_days is not None and args.recent_days < 1:
        raise ValueError("--recent_days must be at least 1")
    if args.evolve and len(args.only) != 1:
        raise ValueError("--evolve needs exactly one table in --only")
    return args


def read_text(location: str) -> str:
    if not location.startswith("s3://"):
        with open(location) as f:
            return f.read()
    import boto3

    bucket, _, key = location[len("s3://"):].partition("/")
    return boto3.client("s3").get_object(Bucket=bucket, Key=key)["Body"].read().decode()


def build_session(bucket: str):
    from pyspark.sql import SparkSession

    return (SparkSession.builder
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.glue", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.glue.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
        .config("spark.sql.catalog.glue.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        # the default pool of 50 S3 connections ran out when 1,816 files were rewritten at once
        .config("spark.sql.catalog.glue.http-client.apache.max-connections", "500")
        .config("spark.sql.catalog.glue.warehouse", f"s3://{bucket}/warehouse/")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate())


def main(argv=None):
    args = parse_args(sys.argv[1:] if argv is None else argv)
    cfg = parse_config(read_text(args.config), args.stage)
    tables = select_tables(cfg, args.only)
    if not tables:
        print("no tables to compact")
        return
    spark = build_session(args.silver_bucket)
    failed = []
    try:
        for entry in tables:
            try:
                compact_table(spark, "glue", entry, cfg, full=args.full,
                              recent_days=args.recent_days, evolve=args.evolve)
            except Exception as err:  # noqa: BLE001 - go on with the other tables, fail at the end
                print(f"ERROR compact {entry['table']}: {type(err).__name__}: {err}")
                failed.append(entry["table"])
    finally:
        spark.stop()
    if failed:
        raise SystemExit(f"compaction failed for: {', '.join(failed)}")


if __name__ == "__main__":
    main()
