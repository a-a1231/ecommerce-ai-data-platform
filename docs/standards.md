# Standards

Short rules for every table, file and resource in the platform. Examples are real names from this repo (`<stage>` is `beta`, `gamma` or `prod`).

## S1 Layers
- Buckets: `edp-<stage>-<layer>-<account>`, for example `edp-beta-landing-496744632397`, `edp-beta-bronze-496744632397`, `edp-beta-silver-496744632397`, `edp-beta-gold-496744632397`.
- Glue databases: `edp_<stage>_<layer>`, for example `edp_beta_bronze`, `edp_beta_silver`, `edp_beta_gold`. Other AWS resources: `edp-<stage>-<component>` (`edp-beta-bronze-load`).

## S2 Gold tables
- New Gold tables are named `fact_`, `dim_` or `agg_` (for example `fact_orders`, `dim_customer`).
- The three dashboard models keep their names: `order_revenue`, `completed_orders`, `daily_revenue`.

## S3 Columns
- `lowercase_with_underscores`, and the same name everywhere: `customer_id` is `customer_id` in Bronze, Silver and Gold.
- `_ts` is a UTC timestamp (`order_ts`, `payment_ts`, `return_ts`).
- `_date` is a business day in `America/New_York` (the Silver and dbt business day).
- `_amount` is money (`total_amount`, `discount_amount`, `refund_amount`).
- Columns the platform adds start with an underscore (`_op`, `_change_ts`, `_seq`, `_ingested_at`, `_batch_id`).

## S4 Partitions
- Silver: by business date, as built (`order_ts` in `America/New_York`).
- Dimension tables (for example Silver `order_status` and `products`): no partition.
- Gold: none (tables are small and rebuilt in full).
- Bronze: by ingestion day (`_ingested_at`). To build in Platform 5.

## S5 Files
- Parquet files target about 128 MB, with regular compaction of small files. To build in Platform 5.

## S6 Retention
- Landing: 30 days, as built (`config/s3/landing-lifecycle.json`).
- Bronze: kept forever.
- Iceberg tables (Bronze, Silver, Gold): snapshots kept 7 days, always at least the last 5. The Bronze and Silver jobs expire them as their last step (`glue/iceberg_maintenance.py`, Iceberg's `expire_snapshots`, in the job's own Spark; no Glue table optimizers, which bill per hour). A failure logs a warning and never fails the load. Gold tables are rebuilt by dbt, which does not run this yet.
- `_dq_results` and `_quarantine` are kept, in every layer.

## S7 Tags
- Every resource: `project=edp`, `stage=<stage>`, `component=<name>`, plus `owner=data-eng`.
- In CDK the `project`, `stage` and `owner` tags are set per stack in `infra/app.py` (`OWNER` is in `infra/stages.py`); `component` comes from `tag_component`.

## S8 Table descriptions and owners
- Every table has a description and an owner.
- dbt: `description` plus `meta: {owner: data-eng}` on every model and source in `dbt/models/schema.yml` and `dbt/models/sources.yml` (checked by `tests/test_infra.py`).
