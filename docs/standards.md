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
- Parquet files target about 128 MB, with regular compaction of small files: the `edp-<stage>-maintenance` Glue job (`glue/iceberg_maintenance.py`, tables in `config/maintenance/tables.json`) rewrites the last 7 days of the listed tables, sorted, and the `iceberg_maintenance` Airflow DAG starts it daily (beta). Files of different partitions are never merged, so a table with one small file per partition stays as it is.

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

## S9 Gold is built blue-green
- dbt builds every Gold model into `edp_<stage>_gold_blue` or `edp_<stage>_gold_green`, whichever is not live, and runs all tests there (`dbt/gold_build.sh`). Only if the whole build passes (warnings are fine) are the thin views in `edp_<stage>_gold` repointed to the new colour (`dbt run-operation switch_gold_views`). A failed build leaves the views on the old colour, so a bad build never reaches dashboards or Text-to-SQL.
- Readers use `edp_<stage>_gold.<table>` only, never a colour database. The view names are the model names, so queries do not change.
- Fixed, not coloured, in `edp_<stage>_gold`: the snapshot `snap_customers`, `_dq_results`, `dq_history` and `dq_daily` (history must survive a switch).
- The live colour is read from the view `fact_orders` (`dbt/gold_colour.py`); there is no extra state to keep in step. The first build after the old layout drops each old table just before its view is created.
- The colour databases are created in CDK (`edp-<stage>-lakehouse`, tagged like the Gold database); the Airflow `dbt_build` task runs the script. The Silver rollback (`glue/silver_dq.py`) and the Bronze snapshot-summary check protect the layers below in the same spirit: a failed run leaves the last good state.
- The old colour is kept as the instant rollback (repoint the views) until the next build overwrites it. It costs storage for one extra copy of Gold.

## S10 Silver backfill
Re-running a past day is the manual DAG `backfill_silver` (params `start_date`, `end_date`, `tables`), never an edit of the nightly run. Each (table, day) is one Glue run of `silver_load.py --backfill_day YYYY-MM-DD`: it reads only the Bronze rows whose `_change_ts` is on that day, skips keys that changed again later (their latest change belongs to a later day), and then runs the same clean, DQ, MERGE and rollback as the nightly. The MERGE only touches a row for a change that is not older than the one Silver holds. A backfill is logged in `_silver_runs` with status `backfill <day>`, so it never moves the nightly's read start (`max(run_time)` where status is `success`). Chunks run one at a time (pool `backfill`, 1 slot, priority below the nightly) and one blue-green Gold build (S9) follows when all have passed. The nightly Silver load and a backfill chunk share one Glue job, which allows one run at a time; the one that starts second is refused and retried.

## S11 Alerts
Everything goes to the stage's SNS topic `edp-<stage>-alerts`, tagged in the message: **[HIGH]** a person acts now, **[MEDIUM]** look today. Email subscription: set `EDP_ALERT_EMAIL` when deploying (the address is not in git) and confirm AWS's mail once.

| Level | What | How |
|---|---|---|
| HIGH | any `edp-<stage>-*` Glue job FAILED, TIMEOUT or STOPPED (a stopped run outside the state machine is a load nobody reruns) | EventBridge rule `load-failed` (no alarm) |
| HIGH | critical DQ issue | alarm `edp-beta-dq-critical` (beta only) |
| HIGH | Silver orders not loaded for 26 h | the Silver job puts `SilverLoadSuccess` (Stage, Table=orders) on a nightly success; alarm `high-silver-orders-stale`, missing data breaches |
| MEDIUM | DynamoDB stream Lambda errors > 0 in 5 min | alarm `medium-ddb-stream-errors` |
| MEDIUM | DMS CDC latency > 15 min | alarm `medium-dms-cdc-latency` (missing is fine: DMS runs in sessions); needs the names `edp-<stage>-dms` and `edp-<stage>-dms-<source>` (`stages.py`) |
| MEDIUM | DMS task failed | EventBridge rule `dms-task-failed` |
| MEDIUM | Airflow task failed after its retries | `on_failure_callback` publishes to the topic (`airflow/dags/edp_alerts.py`), no alarm |

A CloudWatch alarm's email subject is fixed by AWS, so the new alarms carry the level in their name. Alarms are per stage (`Stage.alarms`, `Stage.silver_nightly`): freshness only where a nightly Silver load runs (beta, prod), Lambda and DMS in beta and gamma; the account keeps to 10 CloudWatch alarms (7 now). CD gets the email from the repository secret `EDP_ALERT_EMAIL`, read when its synth job builds the assembly.
