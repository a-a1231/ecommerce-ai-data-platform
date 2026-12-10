# P2 Silver: numbers measured on beta (10 Dec 2026)

All numbers come from Athena (workgroup primary) and the Glue job `edp-beta-silver-load`, beta only.

## Run

Four tables loaded: orders, order_items, payments, order_status.

The first orders run failed: Iceberg reserves `_file` as a metadata column, and Bronze tables carry a `_file` column. The fix reads only the Bronze columns Silver needs (`select_bronze`: the config columns plus `_op`, `_change_ts`, `_seq`, `_ingested_at`, `_batch_id`).

| Table | Bronze rows read | Silver rows | Duplicates dropped | Rejects | Flagged |
|---|---|---|---|---|---|
| orders | 15,448 | 7,993 | 0 | 0 | 0 |
| order_items | 33,650 | 19,098 | 0 | 0 | 0 |
| payments | 14,949 | 8,266 | 0 | 0 | 0 |
| order_status | 8,287 | 5,987 | 0 | 0 | 0 |

## Checks (step 2·5)

| Table | Silver rows | Distinct keys | In Silver, not expected | Expected, not in Silver | Deleted keys removed |
|---|---|---|---|---|---|
| orders | 7,993 | 7,993 | 0 | 0 | 11 |
| order_items | 19,098 | 19,098 | 0 | 0 | 54 |
| payments | 8,266 | 8,266 | 0 | 0 | 48 |
| order_status | 5,987 | 5,987 | 0 | 0 | 3 |

- Expected keys were computed independently from Bronze: the latest row per key (`_change_ts`, `length(_seq)`, `_seq`, `_ingested_at`, `_batch_id`, all descending) that is not `_op = 'D'`.
- No deleted key is still in Silver. 0 flagged rows and 0 rejects in every table.
- Orders on 2026-10-03 (UTC): Marketing's old query counted 3,846 rows. Silver has 1,914 distinct orders that day, 1,830 of them not cancelled and not test (80 cancelled, 4 test, 84 either).

## Idempotency (step 2·6)

A rerun on orders with `--as_of 2026-12-10` read 15,448 rows (all of Bronze) and re-merged them.

| | Before | After |
|---|---|---|
| `count(*)` | 7,993 | 7,993 |
| `count(distinct order_id)` | 7,993 | 7,993 |
| Checksum (all columns except `_batch_id`) | 369551428F95CAC2 | 369551428F95CAC2 |

An earlier rerun with `--as_of 2026-10-04` read 0 rows, so it proved nothing (see the lesson below).

## Lesson

The read window uses `_change_ts`, which is the capture time (6 to 7 Dec 2026 in Bronze), not the order date (October). Use today's date as `--as_of`. A date near the order dates reads nothing.
