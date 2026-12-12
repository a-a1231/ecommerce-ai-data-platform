"""Bronze -> Silver: one generic Glue job, driven by config/silver/<table>.json.

    --table <any table with a config/silver/<table>.json>  --stage beta  --as_of 2026-12-09

Steps (each one is a small function that takes and returns DataFrames, so they run locally):
read_window -> split_rejects -> drop_retry_duplicates -> latest_per_key -> clean ->
data quality checks (silver_dq.py) -> MERGE -> table checks.
The logic is Spark SQL; Python only builds the SQL text from the config and wires the steps.
Nothing at import time touches Spark, AWS or Glue.
"""

import argparse
import json
import sys
from datetime import UTC, date, datetime, timedelta

import dq_alerts
import iceberg_maintenance
import silver_dq

ACCOUNT = "496744632397"
WINDOW_DAYS = 30
VIEW = "_silver_in"  # temp view name each step registers its input under

# Columns every Silver table gets besides the business columns (and the constants from the config).
META_COLUMNS = (
    ("_change_ts", "timestamp"),
    ("_batch_id", "string"),
    ("_is_valid", "boolean"),
    ("_dq_reason", "string"),
)
RUNS_DDL = (
    "table_name string, as_of date, run_time timestamp, rows_read bigint, "
    "duplicates_dropped bigint, rejects bigint, flagged bigint, rows_in_silver bigint, "
    "status string"
)
REJECTS_DDL = "table_name string, reason string, raw_row string, run_time timestamp"
QUARANTINE_DDL = ("run_id string, `table` string, key string, rule string, reason string, "
                  "_change_ts timestamp, quarantined_at timestamp")


# --- config ---------------------------------------------------------------
def parse_config(text):
    """Read and check one config/silver/<table>.json."""
    cfg = json.loads(text)
    names = {c["name"] for c in cfg["columns"]}
    for need in ("table", "bronze_table", "keys", "columns"):
        if need not in cfg:
            raise ValueError(f"silver config is missing '{need}'")
    for key in cfg["keys"]:
        if key not in names:
            raise ValueError(f"key {key} is not in columns")
    for key in ("renames", "status_map", "constants", "validity"):
        cfg.setdefault(key, {})
    cfg["validity"].setdefault("non_negative", [])
    cfg["validity"].setdefault("accepted", {})
    cfg.setdefault("partition", None)
    silver_dq.settings(cfg)  # fail early on a bad "dq" section
    return cfg


def target_name(cfg, source):
    return cfg["renames"].get(source, source)


def key_types(cfg):
    types = {c["name"]: c["type"] for c in cfg["columns"]}
    return [(k, types[k]) for k in cfg["keys"]]


def _lit(text):
    return "'" + str(text).replace("'", "''") + "'"


def _ts(value):
    return f"TIMESTAMP '{value:%Y-%m-%d %H:%M:%S}'"


def _run_sql(df, template):
    """Register df as the input view and run template (which reads FROM {v})."""
    df.createOrReplaceTempView(VIEW)
    return df.sparkSession.sql(template.format(v=VIEW))


# --- step 0: read only what Silver needs ----------------------------------
# Bronze also has _file, _source_system ...; Iceberg reserves _file as a metadata column, so a
# frame that carries it cannot be cached or written. Select the columns by name instead.
BRONZE_STANDARD = ("_op", "_change_ts", "_seq", "_ingested_at", "_batch_id")


def bronze_columns(cfg):
    return [c["name"] for c in cfg["columns"]] + list(BRONZE_STANDARD)


def select_bronze(bronze, cfg):
    """Only the config columns plus the standard columns the steps below use."""
    return bronze.select(*bronze_columns(cfg))


# --- step 1: the read window ----------------------------------------------
def read_window(bronze, last_run_ts, as_of):
    """New since the last successful run, plus every change in the 30 days up to now.

    last_run_ts None (first run) reads all of Bronze. last_run_ts is the START time of the last
    successful run (run_time), so a row ingested while that run was going is read again.
    The window has no upper bound: with one (a change before as_of only) a delete that happened
    on the as_of day was left out while the insert before it was read, and the MERGE put the
    deleted row back until the next day's run (orders 6137, 6295, 6614, 7749 on beta).
    """
    if last_run_ts is None:
        return bronze
    start = datetime(as_of.year, as_of.month, as_of.day) - timedelta(days=WINDOW_DAYS)
    cond = f"_ingested_at > {_ts(last_run_ts)} OR _change_ts >= {_ts(start)}"
    return _run_sql(bronze, f"SELECT * FROM {{v}} WHERE {cond}")


def read_day(bronze, cfg, day):
    """Backfill: the Bronze rows whose _change_ts falls on this one day [day, day+1), except keys
    that changed again after the day. Their latest change is a later day's job; replaying the old
    one would put back a row that a later change updated or deleted."""
    start = datetime(day.year, day.month, day.day)
    end = start + timedelta(days=1)
    same_key = " AND ".join(f"later.{k} = b.{k}" for k in cfg["keys"])
    return _run_sql(
        bronze,
        f"SELECT * FROM {{v}} b WHERE b._change_ts >= {_ts(start)} AND b._change_ts < {_ts(end)} "
        f"AND NOT EXISTS (SELECT 1 FROM {{v}} later WHERE {same_key} "
        f"AND later._change_ts >= {_ts(end)})",
    )


# --- step 2: rows without a usable key ------------------------------------
def split_rejects(df, cfg, run_time):
    """Return (good rows, rejects). A key that is null or will not cast to its type is a reject."""
    checks = [(k, f"try_cast({k} AS {t}) IS NULL") for k, t in key_types(cfg)]
    bad = " OR ".join(c for _, c in checks)
    reason = ", ".join(f"CASE WHEN {c} THEN {_lit('missing or invalid key ' + k)} END"
                       for k, c in checks)
    good = _run_sql(df, f"SELECT * FROM {{v}} WHERE NOT ({bad})")
    rejects = _run_sql(
        df,
        f"SELECT {_lit(cfg['table'])} AS table_name, concat_ws('; ', {reason}) AS reason, "
        f"to_json(struct(*)) AS raw_row, CAST({_ts(run_time)} AS timestamp) AS run_time "
        f"FROM {{v}} WHERE {bad}",
    )
    return good, rejects


# --- step 3: retry duplicates ---------------------------------------------
def drop_retry_duplicates(df, cfg):
    """Same key + same _seq is one change: keep the first ingested. NULL _seq is never a dup."""
    keys = ", ".join(cfg["keys"])
    out = _run_sql(
        df,
        f"SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY {keys}, _seq "
        f"ORDER BY _ingested_at ASC, _batch_id ASC) AS _rn FROM {{v}}) "
        f"WHERE _seq IS NULL OR _rn = 1",
    )
    return out.drop("_rn")


# --- step 4: latest version per key ---------------------------------------
def latest_per_key(df, cfg):
    """One row per key. _seq is digits of different lengths, so compare length first.

    If time and _seq cannot decide (a DMS file without a sequence column has one time per
    transaction and NULL _seq), the operation does: D before U before I, so a delete wins.
    Keys are never reused, so nothing is re-inserted after its delete.
    """
    keys = ", ".join(cfg["keys"])
    out = _run_sql(
        df,
        f"SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY {keys} "
        f"ORDER BY _change_ts DESC, length(_seq) DESC NULLS LAST, _seq DESC NULLS LAST, "
        f"CASE _op WHEN 'D' THEN 3 WHEN 'U' THEN 2 WHEN 'I' THEN 1 ELSE 0 END DESC, "
        f"_ingested_at DESC, _batch_id DESC) AS _rn FROM {{v}}) WHERE _rn = 1",
    )
    return out.drop("_rn")


# --- step 5: clean --------------------------------------------------------
def _base(col, df_types):
    """The source column, with blank text read as NULL."""
    n = col["name"]
    if df_types.get(n) == "string" and col["type"] != "string":
        return f"NULLIF(trim({n}), '')"
    return n


def _value(col, cfg, df_types):
    n, t = col["name"], col["type"]
    base = _base(col, df_types)
    codes = cfg["status_map"].get(n)
    if codes:
        whens = " ".join(f"WHEN {base} = {_lit(c)} THEN {_lit(v)}" for c, v in codes.items())
        return f"CASE {whens} END"
    if t == "boolean":
        return (f"CASE lower(trim(CAST({n} AS string))) "
                f"WHEN 'true' THEN true WHEN 'false' THEN false END")
    if t == "string":
        return f"CAST({n} AS string)"
    return f"try_cast({base} AS {t})"


def _problems(col, cfg, df_types):
    """CASE expressions that give a reason text when this column's value is bad, else NULL."""
    n, t = col["name"], col["type"]
    target = target_name(cfg, n)
    val = _value(col, cfg, df_types)
    out = []
    shown = f"CAST({n} AS string)"
    if n in cfg["status_map"]:
        out.append(f"CASE WHEN {n} IS NOT NULL AND ({val}) IS NULL "
                   f"THEN concat({_lit('unknown ' + target + ' code ')}, {shown}) END")
    elif t == "boolean":
        out.append(f"CASE WHEN {n} IS NOT NULL AND ({val}) IS NULL "
                   f"THEN concat({_lit(target + ' is not true or false: ')}, {shown}) END")
    elif t == "string":
        accepted = cfg["validity"]["accepted"].get(target)
        if accepted:
            listed = ", ".join(_lit(a) for a in accepted)
            out.append(f"CASE WHEN {n} IS NOT NULL AND {n} NOT IN ({listed}) "
                       f"THEN concat({_lit('unknown ' + target + ' value ')}, {shown}) END")
    else:
        out.append(f"CASE WHEN {_base(col, df_types)} IS NOT NULL AND ({val}) IS NULL "
                   f"THEN {_lit('unparseable ' + target)} END")
    if target in cfg["validity"]["non_negative"]:
        out.append(f"CASE WHEN ({val}) < 0 THEN {_lit('negative ' + target)} END")
    return out


def clean(df, cfg):
    """Typed Silver columns, currency, _is_valid, _dq_reason. Bad values are flagged, kept."""
    df_types = dict(df.dtypes)
    values = [f"{_value(c, cfg, df_types)} AS {target_name(cfg, c['name'])}"
              for c in cfg["columns"]]
    consts = [f"{_lit(v)} AS {k}" for k, v in cfg["constants"].items()]
    problems = [p for c in cfg["columns"] for p in _problems(c, cfg, df_types)]
    reason = "NULLIF(concat_ws('; ', " + ", ".join(problems) + "), '')" if problems else "NULL"
    inner = _run_sql(
        df,
        f"SELECT {', '.join(values + consts)}, _change_ts, _batch_id, _op, "
        f"CAST({reason} AS string) AS _dq_reason FROM {{v}}",
    )
    final = (
        [target_name(cfg, c["name"]) for c in cfg["columns"]]
        + list(cfg["constants"])
        + ["_change_ts", "_batch_id"]
    )
    return _run_sql(
        inner,
        f"SELECT {', '.join(final)}, _dq_reason IS NULL AS _is_valid, _dq_reason, _op "
        f"FROM {{v}}",
    )


# --- step 6: tables --------------------------------------------------------
def silver_columns(cfg):
    """(name, type) of every column in the Silver table, in order."""
    cols = [(target_name(cfg, c["name"]), c["type"]) for c in cfg["columns"]]
    cols += [(k, "string") for k in cfg["constants"]]
    return cols + list(META_COLUMNS)


def table_ddl(cfg, db, location):
    cols = ", ".join(f"{n} {t}" for n, t in silver_columns(cfg))
    part = f" PARTITIONED BY (days({cfg['partition']}))" if cfg["partition"] else ""
    return (
        f"CREATE TABLE IF NOT EXISTS {db}.{cfg['table']} ({cols}) USING iceberg{part} "
        f"LOCATION {_lit(location)}"
    )


def ensure_tables(spark, cfg, db, bucket):
    spark.sql(table_ddl(cfg, db, f"s3://{bucket}/{cfg['table']}/"))
    spark.sql(f"CREATE TABLE IF NOT EXISTS {db}._rejects ({REJECTS_DDL}) USING iceberg")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {db}._silver_runs ({RUNS_DDL}) USING iceberg")


def table_exists(spark, db, table):
    return spark.sql(f"SHOW TABLES IN {db} LIKE '{table}'").count() > 0


# --- step 7: MERGE ---------------------------------------------------------
def merge_sql(cfg, db, source_view, newest_wins=False):
    """newest_wins (backfill): a matched row is only touched by a change that is not older than
    the one Silver holds, so replaying an old day can never undo a later change."""
    on = " AND ".join(f"t.{k} = s.{k}" for k in cfg["keys"])
    fresh = " AND s._change_ts >= t._change_ts" if newest_wins else ""
    return (
        f"MERGE INTO {db}.{cfg['table']} t USING {source_view} s ON {on} "
        f"WHEN MATCHED AND s._op = 'D'{fresh} THEN DELETE "
        f"WHEN MATCHED AND s._op <> 'D'{fresh} THEN UPDATE SET * "
        f"WHEN NOT MATCHED AND s._op <> 'D' THEN INSERT *"
    )


def merge(spark, cleaned, cfg, db, newest_wins=False):
    cleaned.createOrReplaceTempView("_silver_merge_src")
    spark.sql(merge_sql(cfg, db, "_silver_merge_src", newest_wins))


def current_snapshot(spark, target):
    """Newest snapshot id of the table, or None for a table that has none yet."""
    rows = spark.sql(
        f"SELECT snapshot_id FROM {target}.snapshots ORDER BY committed_at DESC LIMIT 1"
    ).collect()
    return rows[0][0] if rows else None


def rollback_sql(target, snapshot_id):
    """target is catalog.database.table; the procedure wants database.table."""
    catalog, _, name = target.partition(".")
    return f"CALL {catalog}.system.rollback_to_snapshot('{name}', {int(snapshot_id)})"


def metrics_path(bucket, cfg, run_time):
    """One Deequ metrics file per run, so no run rewrites another's (the repository file is
    read, extended and written back whole). Read the history with spark.read.json on the folder."""
    return f"s3://{bucket}/_dq_metrics/{cfg['table']}/{dq_run_id(cfg, run_time)}.json"


# --- data quality results ---------------------------------------------------
def dq_run_id(cfg, run_time):
    return f"{cfg['table']}-{run_time:%Y%m%dT%H%M%SZ}"


def write_dq_results(spark, db, cfg, stage, run_time, results, dq_metrics):
    """results: [(rule, level, outcome, detail)]. Same columns as the Bronze _dq_results."""
    spark.sql(f"CREATE TABLE IF NOT EXISTS {db}._dq_results ({silver_dq.DQ_DDL}) USING iceberg")
    rows = [(run_time, stage, "silver", cfg["dq"]["source"], cfg["table"],
             dq_run_id(cfg, run_time), *r)
            for r in results]
    spark.createDataFrame(rows, silver_dq.DQ_DDL).writeTo(f"{db}._dq_results").append()
    if dq_metrics:
        dq_alerts.publish("silver", *dq_alerts.count_issues((r[1], r[2]) for r in results))


def write_quarantine(spark, db, cfg, run_time, rows):
    """rows: silver_dq.OFFENDER_DDL. Created and appended the way _dq_results is."""
    spark.sql(f"CREATE TABLE IF NOT EXISTS {db}._quarantine ({QUARANTINE_DDL}) USING iceberg")
    rows.selectExpr(
        f"{_lit(dq_run_id(cfg, run_time))} AS run_id", f"{_lit(cfg['table'])} AS `table`",
        "key", "rule", "reason", "_change_ts", f"{_ts(run_time)} AS quarantined_at",
    ).writeTo(f"{db}._quarantine").append()


# --- step 8: the run log ---------------------------------------------------
def run_row(cfg, as_of, run_time, counts, status):
    return (cfg["table"], as_of, run_time, counts.get("rows_read", 0),
            counts.get("duplicates_dropped", 0), counts.get("rejects", 0),
            counts.get("flagged", 0), counts.get("rows_in_silver", 0), status)


def backfill_status(day):
    """A backfill run is logged but is not 'success', so last_success (the nightly read start) is
    unchanged by it."""
    return f"backfill {day.isoformat()}"


def record_run(spark, db, row):
    spark.createDataFrame([row], RUNS_DDL).writeTo(f"{db}._silver_runs").append()


def last_success(spark, db, table):
    if not table_exists(spark, db, "_silver_runs"):
        return None
    row = spark.sql(
        f"SELECT max(run_time) AS t FROM {db}._silver_runs "
        f"WHERE table_name = {_lit(table)} AND status = 'success'"
    ).first()
    return row.t if row else None


# --- the job ----------------------------------------------------------------
def parse_args(argv):
    parser = argparse.ArgumentParser()
    # The allowed tables are the config files (checked in main by check_table), not a list here.
    parser.add_argument("--table", required=True)
    parser.add_argument("--stage", default="beta", choices=["beta", "gamma", "prod"])
    parser.add_argument("--as_of", type=date.fromisoformat, default=None)
    # Re-run one past day from Bronze (_change_ts on that day). Never moves the nightly marker.
    parser.add_argument("--backfill_day", type=date.fromisoformat, default=None)
    parser.add_argument("--silver_bucket", default=None)
    # CDK: true in beta only. Without it, the stage decides.
    parser.add_argument("--dq_metrics", choices=["true", "false"], default=None)
    args, _ = parser.parse_known_args(argv)  # Glue adds its own arguments
    args.as_of = args.as_of or datetime.now(UTC).date()
    args.dq_metrics = (args.dq_metrics == "true" if args.dq_metrics else args.stage == "beta")
    args.silver_bucket = args.silver_bucket or f"edp-{args.stage}-silver-{ACCOUNT}"
    return args


def available_tables(bucket):
    """Every table that has a config file in the job's config folder."""
    import boto3

    prefix = "_jobs/config/silver/"
    found = []
    for page in boto3.client("s3").get_paginator("list_objects_v2").paginate(
            Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            name = obj["Key"][len(prefix):]
            if name.endswith(".json") and "/" not in name:
                found.append(name[:-len(".json")])
    return sorted(found)


def check_table(table, tables):
    """--table must be one of the config files."""
    if table not in tables:
        raise ValueError(f"no config for table {table!r}; the configs are: {', '.join(tables)}")


def load_config(table, bucket):
    import boto3

    obj = boto3.client("s3").get_object(Bucket=bucket, Key=f"_jobs/config/silver/{table}.json")
    return parse_config(obj["Body"].read().decode())


def build_session(bucket):
    from pyspark.sql import SparkSession

    return (SparkSession.builder
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.glue", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.glue.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
        .config("spark.sql.catalog.glue.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.glue.warehouse", f"s3://{bucket}/warehouse/")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate())


def main(argv=None):
    args = parse_args(sys.argv[1:] if argv is None else argv)
    check_table(args.table, available_tables(args.silver_bucket))
    cfg = load_config(args.table, args.silver_bucket)
    spark = build_session(args.silver_bucket)
    db = f"glue.edp_{args.stage}_silver"
    bronze = f"glue.edp_{args.stage}_bronze.{cfg['bronze_table']}"
    run_time = datetime.now(UTC).replace(microsecond=0)
    counts = {}
    status = "failed"
    try:
        first_run = not table_exists(spark, db, cfg["table"])
        ensure_tables(spark, cfg, db, args.silver_bucket)
        last = None if first_run else last_success(spark, db, cfg["table"])
        source = select_bronze(spark.table(bronze), cfg)
        if args.backfill_day:
            raw = read_day(source, cfg, args.backfill_day).cache()
        else:
            raw = read_window(source, last, args.as_of).cache()
        counts["rows_read"] = raw.count()
        good, rejects = split_rejects(raw, cfg, run_time)
        counts["rejects"] = rejects.count()
        if counts["rejects"]:
            rejects.writeTo(f"{db}._rejects").append()
        keyed = good.cache()
        deduped = drop_retry_duplicates(keyed, cfg)
        latest = latest_per_key(deduped, cfg)
        cleaned = clean(latest, cfg).cache()
        counts["duplicates_dropped"] = keyed.count() - deduped.count()
        counts["flagged"] = cleaned.where("NOT _is_valid").count()
        target = f"{db}.{cfg['table']}"

        def merge_batch():
            merge(spark, cleaned, cfg, db, newest_wins=bool(args.backfill_day))
            counts["rows_in_silver"] = spark.table(target).count()

        silver_dq.checked_merge(
            cleaned, cfg,
            merge=merge_batch,
            read_table=lambda: spark.table(target),
            save=lambda results: write_dq_results(
                spark, db, cfg, args.stage, run_time, results, args.dq_metrics),
            quarantine=lambda rows: write_quarantine(spark, db, cfg, run_time, rows),
            metrics_path=metrics_path(args.silver_bucket, cfg, run_time),
            snapshot=lambda: current_snapshot(spark, target),
            rollback=lambda snap: spark.sql(rollback_sql(target, snap)).collect(),
            run_ms=int(run_time.timestamp() * 1000),
        )
        status = backfill_status(args.backfill_day) if args.backfill_day else "success"
        print(f"{cfg['table']}: {counts}")
        if not args.backfill_day:  # a replayed old day says nothing about how fresh Silver is
            dq_alerts.publish_fresh(args.stage, cfg["table"])
        iceberg_maintenance.expire_snapshots(spark, target)  # last step; never fails the load
    finally:
        try:
            record_run(spark, db, run_row(cfg, args.as_of, run_time, counts, status))
        finally:
            silver_dq.stop_spark(spark)


if __name__ == "__main__":
    main()
