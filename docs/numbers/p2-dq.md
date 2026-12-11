# Data quality: the 5 injected problems on beta (11 Dec 2026)

Test tooling: `scripts/inject_bad_day.py` (generator switches, seed 42, scale small). Beta had days 0-3 (to 4 Oct).
Round 1 = day 4 (5 Oct): half_volume, new_status_value, duplicate_id, empty_customer_id.
Round 2 = day 5 (6 Oct): renamed_column. Orders, order_items and payments went to landing as DMS-layout Parquet
(`...-injected-roundN.parquet`); order_status went through DynamoDB (stream -> Lambda -> landing). No RDS or DMS.
Loads were run by hand (stage_check.py); Airflow was not used (see PR).

## The 5 problems

| Problem | Layer | Level | What happened | Evidence |
|---|---|---|---|---|
| new_status_value | Silver `order_status` | critical | 48 inserts set to `on_hold`; Silver `AllowedValues "status"` failed (0.9948), the batch was **not merged**, 47 rows quarantined | Silver `_dq_results` 20:57 UTC; `_quarantine` +47 (order_id 8014-8941, "unknown status value on_hold"); alarm `edp-beta-dq-critical` ALARM; dbt skipped |
| renamed_column | Bronze `orders` | critical | `total_amount` arrived as `order_total`; the file failed `ColumnExists "total_amount"`, the orders batch was **not loaded**, the file moved to `landing/_quarantine` | Bronze `_dq_results` 21:01 UTC; `_quarantine/orders/orders-20261211T210143Z/` (+ `_reason.json`); DQIssues bronze/critical = 1 |
| empty_customer_id | Silver `orders` | warning | 48 inserts with `customer_id = ''`; `NotBlank "customer_id"` failed (0.9946), data still merged (47 remain in Silver) | Silver `_dq_results` 20:47 UTC; DQIssues silver/warning = 1 |
| duplicate_id | Silver `orders` | none (absorbed) | 19 extra copies of an `order_id`; Silver keeps the latest version per key, so no duplicate reached the table; `IsUnique` passed | Silver orders: count(*) = count(distinct order_id) = 8,956 after round 1 (11,049 = 11,049 after recovery) |
| half_volume | Silver `orders` | warning (late) | 5 Oct had 988 inserts instead of ~1,958 (970 missing). **Not judged when loaded** (see gap). After round 2 loaded 6 Oct it was judged: 1,019 orders, a warning only | Silver `_dq_results` (recovery run) `Rows per day >= 1500 | Failed | 2026-10-05: 1019` (orders), 2,316 (order_items, min 3,500), 1,053 (payments), 1,019 (order_status) |

Bronze checks only columns, row count and freshness, so none of the round 1 switches could be caught there.
The Gold dbt build raised one warning after recovery: 4 Silver orders without an `order_status` row (`relationships` test).

## The half-volume gap and its Day 8 fix

`glue/silver_dq.py` `day_counts()` judges only "full" days: the table's first and last business day (America/New_York)
are left out as partial (`day > lo AND day < hi`). After round 1 the injected 5 Oct was the last day in Silver `orders`,
so the volume rules ran on 4 other days ("4 full day(s)") and the half day went unseen. It was judged only once a later day existed.
Even then the bands (critical < 1,000, warning < 1,500) are absolute: a half-volume day at 1,019 is only a warning.

Day 8 fix (not built): judge the last day as soon as the load shows the source has moved past it, and add a relative rule
(for example a day below 70% of the trailing 7-day median is critical), so a halved day is critical on the load that brings it.

## Recovery

- order_status: the 17 `on_hold` items still in DynamoDB were set back to `placed` (real source path); 17 stream rows landed.
- orders: the bad round-2 file was deleted from landing (quarantine copy kept) and a corrected file written
  (`...-injected-round2-corrected.parquet`, `total_amount`, same rows).
- Bronze orders, order_status, payments, then Silver orders, order_items, payments, order_status: all 7 runs passed
  (0 critical; volume warnings on 5 Oct). dbt build ran (no Silver critical): PASS 35, WARN 1, ERROR 0.
- Silver `_quarantine` unchanged at 48 rows; `landing/_quarantine` unchanged.
- Alarms: `edp-beta-dq-critical` back to OK; `edp-beta-dq-warning` is in ALARM from the real warnings above (the 5 Oct volume
  warnings and the dbt relationships warning), not cleared by the recovery.

| Gold table | Before | After |
|---|---|---|
| order_revenue | 7,991 | 11,049 |
| completed_orders | 1,051 | 4,007 |
| daily_revenue | 5 | 7 |

## Cost

About 17 Glue runs of 2-3 minutes (2 from Airflow, 8 by hand in the first pass, 7 recovery), plus Athena queries and one dbt build:
roughly $3-4 estimated, not read from billing. No RDS or DMS.
