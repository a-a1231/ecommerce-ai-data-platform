-- Bronze funnel_events (Iceberg v2, append only; Athena creates v2 tables, it has no format-version
-- property). Flink SQL cannot express days(event_time), so
-- scripts/flink_up.sh creates the table once with this Athena DDL (IF NOT EXISTS); Flink only inserts.
-- Same layout as the other Bronze tables: s3://edp-beta-bronze-496744632397/warehouse/<db>.db/<table>.
-- Timestamps are Iceberg `timestamp` (UTC wall clock), like the other Bronze tables.
CREATE TABLE IF NOT EXISTS edp_beta_bronze.funnel_events (
  event_id        string,
  event_type      string,
  session_id      string,
  event_time      timestamp,
  device          string,
  category        string,
  region          string,
  _ingested_at    timestamp,
  _kafka_partition int,
  _kafka_offset   bigint
)
PARTITIONED BY (day(event_time))
LOCATION 's3://edp-beta-bronze-496744632397/warehouse/edp_beta_bronze.db/funnel_events'
TBLPROPERTIES (
  'table_type' = 'ICEBERG',
  'format' = 'parquet'
)
