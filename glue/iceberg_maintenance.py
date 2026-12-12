"""Iceberg housekeeping shared by the Bronze and Silver jobs (shipped with --extra-py-files).

expire_snapshots runs Iceberg's own procedure on the table the job just wrote: it only deletes
snapshots older than 7 days (always keeping the last 5) and the files only they used. It runs in the
job's own Spark session, so it costs nothing extra (no Glue table optimizers, which are billed per
hour). It must never fail a load, so any error is logged as a warning.
"""

from __future__ import annotations

KEEP_DAYS = 7
RETAIN_LAST = 5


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
