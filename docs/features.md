# Features

Definitions for the ML feature groups (SageMaker Feature Store), and how the daily build computes them. Agreed as A A A A on Day 11. Built by `glue/feature_build.py` (Day 11 Task 2) into two Iceberg tables in `edp_<stage>_features`: `customer_features_daily` and `product_features_daily`, partitioned by `feature_date`. Loading them into the Feature Store is a later task.

## Counted orders

An order is **counted** when it counts for revenue, exactly as in the Day 5 rules (`order_revenue.counts_for_revenue`): the Silver row is valid (`_is_valid`), the order is not a test order, it is not cancelled (neither `orders.status` nor `order_status.status`), and it has a captured payment (`captured`, `partially_refunded` or `refunded`).

**Value** of a counted order = `order_revenue.net_revenue` (amount minus discounts minus the product share of refunds; no tax or shipping).

Every feature below uses counted orders only. Units are the `quantity` of the valid Silver `order_items` lines of counted orders.

## Feature groups

| Group | Entity key | Feature | Definition | Type |
|---|---|---|---|---|
| customer | `customer_id` | `order_count_30d` | Counted orders of the customer in the 30 days up to and including the feature day | int |
| customer | `customer_id` | `avg_order_value_90d` | Mean `net_revenue` of the customer's counted orders in the last 90 days | double |
| customer | `customer_id` | `return_rate_90d` | Units returned ÷ units sold, over the customer's counted orders in the last 90 days | double |
| customer | `customer_id` | `days_since_last_order` | Whole calendar days (America/New_York) from the date of the customer's latest counted order to the feature day; 0 if it was that day | int |
| product | `product_id` | `product_return_rate_90d` | Units returned ÷ units sold for the product, over counted orders in the last 90 days | double |

Each group also carries the record identifier (the entity key) and `event_time`.

## Rules

- **Business day** means every calendar day in `America/New_York` (Monday to Sunday, weekends included; the platform business day behind the `_date` columns). Windows and `days_since_last_order` count these calendar days. "Last 30 days" is the feature day and the 29 days before it; "last 90 days" is the feature day and the 89 days before it.
- **Return rate** = units returned ÷ units sold. Units sold are the `quantity` of counted order lines in the window. Units returned are the `quantity` of those lines that have a return (the return table has no quantity, so a returned line counts whole, as in `agg_weekly_returns_by_product`). Only returns that happened by the end of the feature day count (`return_ts` ≤ `event_time`), so a feature row never sees a later return. The return is attached to the order's window, not to the day of the return.
- **Product rate floor:** `product_return_rate_90d` is null when the product sold fewer than 5 units in the window. The customer `return_rate_90d` has no floor (null only when no units were sold).
- **No history in the window** (the entity has a row, but no counted order in the window): `order_count_30d` = 0 and `avg_order_value_90d`, `return_rate_90d` and `product_return_rate_90d` are null. `days_since_last_order` is not windowed (the latest counted order, however old), so a row always has it. An entity with no counted order at all has no row.
- **Grain:** one row per business day (calendar day, America/New_York) per entity, for each day on which the entity has at least one counted order so far, counted as known at that day's `event_time`. Once an entity has a counted order, it gets a row on every later day; before its first counted order it has no row. (If a late cancellation takes away the entity's only counted order, its rows stop from the day the cancellation is known.)
- **event_time** = the end of that business day (23:59:59.999 US-Eastern, stored in UTC ISO-8601). Feature values use only data known by `event_time`, so training joins by point in time cannot leak the future. **Rows are frozen once written:** a row holds the values as known at its `event_time` and is never rewritten. A late cancellation or refund does not change past days' rows; it only affects rows from the day it becomes known (the day of the change in `America/New_York`).

## As known at event_time

Silver keeps only the latest version of each row, so "as known at `event_time`" is rebuilt from the business timestamp of each event; only events with a timestamp ≤ `event_time` are used. The job checked on the beta data (Day 11, step 0) that every event has one:

| Event | Column | Note |
|---|---|---|
| order placed | `orders.order_ts` | equals `order_status.placed_at` on every row |
| payment captured | `payments.payment_ts` | the first payment with status `captured`, `partially_refunded` or `refunded`; the same `payment_ts` before and after a refund |
| order cancelled | `order_status.cancelled_at` (status `cancelled`) | `orders.updated_at` when only `orders.status` says cancelled (equal to `cancelled_at` on all 408 cancelled orders); `order_ts` if neither is dated |
| refund | `returns_refunds.refund_ts` (amount `refund_amount`) | the rest of `payments.refund_amount` (a full refund, a cancellation) is dated by `payments.updated_at`, the payment's last change |
| return | `returns_refunds.return_ts` | |

`orders.is_test` is set when the order is placed and nothing changes it. `_is_valid` is the flag of the row's latest load. Both are fixed attributes: they are used as they are now, never as of a day.

The refund date is the one approximation: `payments` has no refund timestamp of its own, so a refund that is not in `returns_refunds` is dated by the payment's last change. If a payment is refunded twice that way, both amounts are dated by the later one.

## Build and checks

- **Range:** `--start_date` and `--end_date` (America/New_York, inclusive). By default: the day after the last `feature_date` written, up to the latest order date; nothing new ends the job with "no new day". The first run starts on the first day with an order.
- **Writes:** one atomic Iceberg overwrite per table of exactly the partitions in the range. Other days are never touched, so with the default range past rows stay frozen. A rerun of a day gives identical rows, because it rebuilds from event timestamps.
- **Checks before anything is written** (Deequ and plain Spark): unique (entity, `feature_date`); keys and `event_time` not null; counts, values and `days_since_last_order` ≥ 0; rates in [0, 1] or null; the first day of the range within 0.8 to 1.5 times the last day already written before it (only when that day has 20 rows or more; a first backfill has nothing to compare with, and days inside one run are not compared with each other, because cumulative rows grow fast in the first days of a history); and a reconciliation: the orders the job counts at the latest data day are exactly the orders of `order_revenue` where `counts_for_revenue` (from the live Gold colour), with the same `net_revenue`. The job counts at the latest event in Silver (never before the end of the latest order day), so a refund or cancellation after that day does not look like a difference. A critical failure writes nothing and fails the job, which alerts: every failure is logged first (`CHECK FAILED: ...`), then py4j's callback server is shut down and Spark stopped (as `silver_dq.stop_spark`), then the error is raised, so the job fails in seconds with its message.
- **Run:** Airflow `silver_gold`, task `feature_build`, after `dbt_build` (beta). A failure alerts and blocks nothing else.

Orders with no customer (a blank or null `customer_id`) count for revenue and in the reconciliation but give no customer feature row; the job logs how many, a check fails if a blank id reaches the table, and the ingest skips a blank id as a second guard.

## Feature Store

The two feature tables are sent to SageMaker Feature Store (beta; CDK in `infra/stacks/lakehouse.py`, `_feature_store`).

| Feature group | Record identifier | Features (type) |
|---|---|---|
| `edp-<stage>-customer-features` | `customer_id` (String) | `order_count_30d` (Integral), `avg_order_value_90d` (Fractional), `return_rate_90d` (Fractional), `days_since_last_order` (Integral) |
| `edp-<stage>-product-features` | `product_id` (Integral) | `product_return_rate_90d` (Fractional) |

Both also have `event_time` (the event time feature, an ISO-8601 String in UTC, for example `2026-10-07T03:59:59.999Z`) and `feature_date` (String, `2026-10-06`).

- **Stores:** online store on, storage type Standard (never InMemory); offline store on, table format Iceberg, in `s3://edp-<stage>-gold-<account>/featurestore/` (not `features/`, which holds the daily feature tables). The offline tables are `edp_<stage>_featurestore.customer_features` and `.product_features` (Glue). SageMaker writes them with the role `edp-<stage>-featurestore-offline-role`, which reaches only that prefix and those two Glue tables.
- **Sending:** the Glue job `edp-<stage>-feature-ingest` (`glue/feature_ingest.py`, Airflow task `feature_ingest` after `feature_build`) sends only the days after the last ingested day. The watermark is `s3://<gold>/featurestore/_state/ingest.json` (`{"customer": "2026-10-06", "product": "2026-10-06"}`), written after a successful default run (no dates, no `--only_ids`). Nothing new ends with "nothing new". With explicit dates the watermark only moves forward; with `--only_ids` (a probe) it is never touched.
- **Order:** the online store keeps the record with the newest `event_time` and ignores an older one, so the rows of one id are sent oldest first (repartition by id, sort by date, one `PutRecord` per row, retries with a growing wait on throttling and server errors).
- **Nulls:** a null feature is left out of the record.
- **D4, no row today:** an id that has a row on day D-1 but none on day D gets `DeleteRecord` (`SoftDelete`) with `event_time` = the end of D. The online store then returns no record (a model sees "no history"), and the offline store keeps the history and gets a record marked deleted. If the id comes back later, its next `PutRecord` (newer `event_time`) makes it live again.
- **Role:** `edp-<stage>-feature-ingest-role` reads `edp_<stage>_features`, may only `PutRecord`, `DeleteRecord` and `GetRecord` on these two groups, and reads and writes only the one state object.

### Online store torn down (Day 11 Task 8)

The online store was a proof, not a need: `docs/numbers/p4-online-offline.md` shows that for C0007850, C0000001, C0002518 and product 1 every online feature value, `feature_date` and `event_time` equals the offline store's latest record. The two feature groups are removed in two steps (a group is deleted by CloudFormation only when it leaves the stack, and only if its removal policy was already DESTROY): first the Airflow task `feature_ingest` is switched off (`FEATURE_INGEST = False` in the DAG; `feature_build` stays on) and the groups are set to DESTROY, then the groups leave the stack. **Kept:** the ingest job and its role, the offline-store role, the Glue database `edp_<stage>_featurestore` with its two tables, and every file under `featurestore/`; SageMaker does not delete the offline data when a group is deleted. Both steps are done: the groups no longer exist (the online store is gone), the offline tables and files remain, and the training set reads them. The ingest job cannot run without the groups; to bring the Feature Store back, re-add the groups in `_feature_store` (the schema is `FEATURE_GROUPS`) and switch `FEATURE_INGEST` on.

## Training set

Run by hand (Glue job `edp-<stage>-training-set`, `glue/training_set.py`; not in Airflow). Arguments `--stage`, `--start_date/--end_date` (feature days; default every day D with D+3 <= the latest order day), `--verify_run <run id>`.

1. **Labels** (`sql/labels/customer_labels.sql` is the same rule in Athena): `label(customer, D)` = 1 if the customer has a counted order (`order_revenue.counts_for_revenue`, live Gold colour, as known today) with a New York order day in D+1..D+3, else 0; only customers with a row in `customer_features_daily` on D. `label_time` = the end of D+3 (New York, in UTC). Table `edp_<stage>_features.customer_labels`, partitioned by `feature_date`, only the range's partitions are overwritten.
2. **Features** come from the Feature Store offline table `edp_<stage>_featurestore.customer_features` (what a model will really see). The offline store keeps every write, so it is first reduced to the latest `api_invocation_time` per (`customer_id`, `event_time`). Then an AS-OF join: for each label row the customer's latest record with `event_time` <= the end of D (a record written for a later day is never used). If that record is a delete there is no training row; the number of such rows ("deleted") and of rows with no record at all ("no_record") is logged.
3. **No-leakage check, before anything is written:** every row has `feature_event_time` <= end of D < `label_time`, `label_time` is the end of D+3, one row per (`customer_id`, `feature_date`), a label of 0 or 1, no blank id, and training rows = labels - drops. A failure is logged (`CHECK FAILED:`), Spark is stopped and the job fails with nothing written.
4. **Output** `edp_<stage>_features.customer_training_set`: `customer_id`, `feature_date`, the 4 features, `feature_event_time`, `label_time`, `label`; partitioned by `feature_date`, the range's partitions overwritten.
5. **Reproducibility:** a run record `s3://<gold>/features/_runs/<run id>.json` holds the snapshot id of every input table read (feature days, the live `order_revenue` colour table, the offline store table) and of both outputs, the range, the drops, and a checksum of the output rows (the sum of a 64-bit hash of each row's columns, so row order does not matter). `--verify_run <run id>` rebuilds in memory from those input snapshots (Iceberg time travel), compares the checksums, also checks the written output snapshots against the record, and writes nothing. It works only while those snapshots exist (table maintenance that expires snapshots ends it).

## Training a model (a proof of the path)

`ml/train_reorder.py` (scikit-learn) turns the training set into a first model: will the customer place a counted order in the next 3 days? It proves features -> labels -> training set -> model, it is not a product model.

- **Split by time:** test = the latest `feature_date` (3 Oct on beta), train = every earlier day (1-2 Oct). Nulls become the median of TRAIN plus a "was null" flag per feature; the scaler is fit on TRAIN only. Logistic regression on the 4 features (and their 4 flags).
- **Output:** `model.joblib` and `metrics.json`: rows train/test, test AUC, test accuracy, the baseline accuracy (always the majority class of TRAIN), base rates, coefficients, and the training-set run id it used (lineage: run record -> snapshots -> model).
- **Data:** `scripts/reorder_run.py export <training set run id>` unloads exactly that run's snapshot of `customer_training_set` (Athena UNLOAD, Parquet, `FOR VERSION AS OF`) to `s3://<gold>/ml/reorder/data/<run id>/`.
- **Where it runs (beta, by hand, not in Airflow):** a SageMaker Pipeline `edp-<stage>-reorder-pipeline` with ONE training step (AWS prebuilt scikit-learn image, `ml.m5.large`, 1 instance, 900 s at most; no endpoint, no model registry). The code is `s3://<gold>/ml/reorder/code/sourcedir.tar.gz`, deployed by CD; the model goes to `ml/reorder/models/`. Start it with `scripts/reorder_run.py pipeline <run id>`. If the Free plan refuses SageMaker training, the same script runs in the Glue Python shell job `edp-<stage>-train-reorder` (`scripts/reorder_run.py glue <run id>`, models under `ml/reorder/models/glue/<run id>/`). Each has its own role: read `ml/reorder/data/` and `code/`, write `ml/reorder/models/`, its logs. `scripts/reorder_run.py check` confirms nothing is left running.

## Descriptions and comments

The text of the four feature tables (`customer_features_daily`, `product_features_daily`, `customer_labels`, `customer_training_set`: one table description and one comment per column) and of the two feature groups lives in one file, `config/metadata/features.json`. It is taken from this document (the feature definitions are copied word for word, without the markdown), not generated; `tests/test_feature_docs.py` checks that it covers every column and every feature.

- **Glue tables:** an Iceberg commit rewrites the Glue table and drops its description and column comments (Day 10). So `feature_build.py` (its two tables) and `training_set.py` (its two tables) put the text back right after every write (`glue/feature_docs.py`): the table is read, only the description and the column comments change, every table parameter (`metadata_location`, `table_type` ...) and column type stays, and the update uses the table's version (a commit in between is retried). The Feature Store's offline tables (`edp_<stage>_featurestore`) are never touched. A run that writes nothing ("no new day") leaves the text as it is.
- **Feature groups:** `feature_ingest.py` sets a description on every feature of the two groups (`UpdateFeatureMetadata`, from the same text) after a successful run, also when there was nothing new. Its role may call `UpdateFeatureMetadata` and `DescribeFeatureGroup` on these two groups only. If a group has a feature the text does not cover (or the other way round) the step fails and changes nothing in that group.
- **Delivery:** the text goes to Silver `_jobs/config/features/features.json` with the scripts, and the three jobs get it as a Glue `--extra-files` (the working directory); `feature_docs.py` is an `--extra-py-files`.

## Today's data

The data spans about 45 days, so "90d" currently means all history. The 30-day and 90-day windows only differ once the history is longer than 30 days, and 90-day features will not be fully exercised until it is longer than 90.

## Open points

- A returned line counts whole because returns carry no quantity. If partial-quantity returns are added, units returned changes to the returned quantity.
- Rows are frozen only while the default range is used. An explicit `--start_date` that reaches back rebuilds those days from the same event timestamps; the result differs from the old rows only through the refund approximation above.
- Grain is cumulative (confirmed): an entity keeps getting a daily row after its first counted order, even on days it does not order, so `days_since_last_order` grows and `order_count_30d` can fall to 0.
