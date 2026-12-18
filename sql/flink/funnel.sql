-- Real-time funnel (docs/funnel.md, "The Flink job"). Run with the SQL client, from a file:
--   docker compose -f docker/kafka/compose.yml exec jobmanager ./bin/sql-client.sh -f /sql/funnel.sql
-- Reads Kafka funnel_events, writes Kafka funnel_metrics, the TaskManager console (print) and the
-- Iceberg table edp_beta_bronze.funnel_events (Bronze). One job, three sinks.
-- Beta only: the Bronze names below are beta's. The Bronze table is created by scripts/flink_up.sh
-- (sql/flink/bronze_funnel_events.sql, Athena DDL: Flink SQL cannot express days(event_time)), and
-- needs the AWS session that flink_up.sh passes to the cluster.

SET 'pipeline.name' = 'edp-funnel';
SET 'parallelism.default' = '1';
-- windows and the sink's timestamps are UTC
SET 'table.local-time-zone' = 'UTC';
-- an empty partition must not stop the watermark
SET 'table.exec.source.idle-timeout' = '30 s';
-- the dedupe state keeps an event_id this long
SET 'table.exec.state.ttl' = '15 min';

-- Source: the contract of docs/funnel.md. event_time is the event time; the watermark is 2 minutes
-- behind the newest event (the generator sends late events up to 120 s).
CREATE TABLE funnel_events (
  event_id   STRING,
  event_type STRING,
  session_id STRING,
  event_time TIMESTAMP_LTZ(3),
  device     STRING,
  category   STRING,
  region     STRING,
  -- where the message came from (Bronze keeps them: replay and lineage)
  _kafka_partition INT    METADATA FROM 'partition' VIRTUAL,
  _kafka_offset    BIGINT METADATA FROM 'offset'    VIRTUAL,
  proc_time AS PROCTIME(),
  WATERMARK FOR event_time AS event_time - INTERVAL '2' MINUTE
) WITH (
  'connector' = 'kafka',
  'topic' = 'funnel_events',
  'properties.bootstrap.servers' = 'kafka:19092',
  'properties.group.id' = 'flink-funnel',
  -- First run: earliest-offset. For a restart without a checkpoint use 'group-offsets'.
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601'
);

-- Bronze: Iceberg on the Glue catalog, files on S3 (S3FileIO), in the Bronze bucket's warehouse like
-- the other Bronze tables. Credentials come from the container environment (AWS_ACCESS_KEY_ID ...).
CREATE CATALOG glue_catalog WITH (
  'type' = 'iceberg',
  'catalog-impl' = 'org.apache.iceberg.aws.glue.GlueCatalog',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  'warehouse' = 's3://edp-beta-bronze-496744632397/warehouse',
  'client.region' = 'us-east-1'
);

-- Sink: one row per window and group. `grain` says which grouping the row is:
--   device                  -> window x device           (category and region are NULL)
--   device_category_region  -> window x device x category x region
-- Rates are NULL when the previous stage has 0 sessions. Key = grain|window_start|group.
CREATE TABLE funnel_metrics (
  msg_key            STRING,
  grain              STRING,
  window_start       TIMESTAMP_LTZ(3),
  window_end         TIMESTAMP_LTZ(3),
  device             STRING,
  category           STRING,
  region             STRING,
  view_sessions      BIGINT,
  add_cart_sessions  BIGINT,
  checkout_sessions  BIGINT,
  order_sessions     BIGINT,
  add_cart_rate      DOUBLE,   -- add_cart / view
  checkout_rate      DOUBLE,   -- checkout / add_cart
  order_rate         DOUBLE    -- order / checkout
) WITH (
  'connector' = 'kafka',
  'topic' = 'funnel_metrics',
  'properties.bootstrap.servers' = 'kafka:19092',
  'key.format' = 'raw',
  'key.fields' = 'msg_key',
  'value.format' = 'json',
  'value.fields-include' = 'EXCEPT_KEY',
  'value.json.timestamp-format.standard' = 'ISO-8601',
  -- Exactly once to the topic: rows become visible when a checkpoint commits (read_committed).
  'sink.delivery-guarantee' = 'exactly-once',
  'sink.transactional-id-prefix' = 'edp-funnel',
  'properties.transaction.timeout.ms' = '600000'
);

CREATE TABLE funnel_console WITH ('connector' = 'print', 'print-identifier' = 'funnel')
  LIKE funnel_metrics (EXCLUDING OPTIONS);

-- Dedupe: keep the first row per event_id (a duplicate has the same id and the same content).
CREATE VIEW deduped AS
SELECT event_id, event_type, session_id, event_time, device, category, region,
       _kafka_partition, _kafka_offset
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY proc_time ASC) AS rn
  FROM funnel_events
)
WHERE rn = 1;

-- Grain 1: 1-minute tumbling window x device. Distinct sessions per stage.
CREATE VIEW by_device AS
SELECT
  window_start, window_end, device,
  COUNT(DISTINCT CASE WHEN event_type = 'view'     THEN session_id END) AS view_sessions,
  COUNT(DISTINCT CASE WHEN event_type = 'add_cart' THEN session_id END) AS add_cart_sessions,
  COUNT(DISTINCT CASE WHEN event_type = 'checkout' THEN session_id END) AS checkout_sessions,
  COUNT(DISTINCT CASE WHEN event_type = 'order'    THEN session_id END) AS order_sessions
FROM TABLE(TUMBLE(TABLE deduped, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end, device;

-- Grain 2: window x device x category x region.
CREATE VIEW by_device_category_region AS
SELECT
  window_start, window_end, device, category, region,
  COUNT(DISTINCT CASE WHEN event_type = 'view'     THEN session_id END) AS view_sessions,
  COUNT(DISTINCT CASE WHEN event_type = 'add_cart' THEN session_id END) AS add_cart_sessions,
  COUNT(DISTINCT CASE WHEN event_type = 'checkout' THEN session_id END) AS checkout_sessions,
  COUNT(DISTINCT CASE WHEN event_type = 'order'    THEN session_id END) AS order_sessions
FROM TABLE(TUMBLE(TABLE deduped, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end, device, category, region;

-- Both grains in one stream, with the three conversions (NULL when the denominator is 0).
CREATE VIEW metrics AS
SELECT
  'device|' || CAST(window_start AS STRING) || '|' || device AS msg_key,
  'device' AS grain, window_start, window_end, device,
  CAST(NULL AS STRING) AS category, CAST(NULL AS STRING) AS region,
  view_sessions, add_cart_sessions, checkout_sessions, order_sessions,
  CASE WHEN view_sessions = 0 THEN CAST(NULL AS DOUBLE)
       ELSE CAST(add_cart_sessions AS DOUBLE) / view_sessions END AS add_cart_rate,
  CASE WHEN add_cart_sessions = 0 THEN CAST(NULL AS DOUBLE)
       ELSE CAST(checkout_sessions AS DOUBLE) / add_cart_sessions END AS checkout_rate,
  CASE WHEN checkout_sessions = 0 THEN CAST(NULL AS DOUBLE)
       ELSE CAST(order_sessions AS DOUBLE) / checkout_sessions END AS order_rate
FROM by_device
UNION ALL
SELECT
  'device_category_region|' || CAST(window_start AS STRING) || '|' || device || '|' || category
    || '|' || region AS msg_key,
  'device_category_region' AS grain, window_start, window_end, device, category, region,
  view_sessions, add_cart_sessions, checkout_sessions, order_sessions,
  CASE WHEN view_sessions = 0 THEN CAST(NULL AS DOUBLE)
       ELSE CAST(add_cart_sessions AS DOUBLE) / view_sessions END AS add_cart_rate,
  CASE WHEN add_cart_sessions = 0 THEN CAST(NULL AS DOUBLE)
       ELSE CAST(checkout_sessions AS DOUBLE) / add_cart_sessions END AS checkout_rate,
  CASE WHEN checkout_sessions = 0 THEN CAST(NULL AS DOUBLE)
       ELSE CAST(order_sessions AS DOUBLE) / checkout_sessions END AS order_rate
FROM by_device_category_region;

-- One job, three sinks: the Kafka topic, the console (the TaskManager's stdout) and Bronze.
-- Bronze gets every event once (the deduped view), append only; a file is committed with each
-- checkpoint (30 s). event_time is stored as UTC wall clock (the session time zone is UTC).
EXECUTE STATEMENT SET
BEGIN
  INSERT INTO funnel_metrics SELECT * FROM metrics;
  INSERT INTO funnel_console SELECT * FROM metrics;
  INSERT INTO glue_catalog.edp_beta_bronze.funnel_events
  SELECT event_id, event_type, session_id, CAST(event_time AS TIMESTAMP(6)), device, category,
         region, CAST(CURRENT_TIMESTAMP AS TIMESTAMP(6)) AS _ingested_at,
         _kafka_partition, _kafka_offset
  FROM deduped;
END;
