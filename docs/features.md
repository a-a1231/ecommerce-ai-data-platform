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

## Today's data

The data spans about 45 days, so "90d" currently means all history. The 30-day and 90-day windows only differ once the history is longer than 30 days, and 90-day features will not be fully exercised until it is longer than 90.

## Open points

- A returned line counts whole because returns carry no quantity. If partial-quantity returns are added, units returned changes to the returned quantity.
- Rows are frozen only while the default range is used. An explicit `--start_date` that reaches back rebuilds those days from the same event timestamps; the result differs from the old rows only through the refund approximation above.
- Grain is cumulative (confirmed): an entity keeps getting a daily row after its first counted order, even on days it does not order, so `days_since_last_order` grows and `order_count_30d` can fall to 0.
