-- Run once after the Athena DDL (scripts/flink_up.sh does it, and it is safe to repeat).
-- Athena writes the table property write.object-storage.path, which Iceberg 1.12 refuses
-- ("deprecated, use write.data.path"), so the first Flink insert fails. Removing it leaves the
-- default data folder (<table>/data), which is the same place.
CREATE CATALOG glue_catalog WITH (
  'type' = 'iceberg',
  'catalog-impl' = 'org.apache.iceberg.aws.glue.GlueCatalog',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  'warehouse' = 's3://edp-beta-bronze-496744632397/warehouse',
  'client.region' = 'us-east-1'
);
ALTER TABLE glue_catalog.edp_beta_bronze.funnel_events RESET ('write.object-storage.path');
