# Drill, 19 Dec 2026: a bad orders file (blameless postmortem)

A drill on beta: the failure was injected on purpose. Times are EST.

## Summary
A landing file held 20 new orders: 10 with an unknown status code, 10 with a negative total. Bronze accepted it. The Silver check on `status` stopped the `orders` batch before the MERGE, so no bad row reached Silver or Gold. The fix had to go through the source, because the rows stayed in Bronze. Two gaps showed up: the negative amounts would **not** have been stopped on their own, and alert delivery to the mailbox was not confirmed.

## Timeline
| Time | What |
|---|---|
| 17:10:35 | bad file landed in `dms/orders/orders/` |
| 17:15:35 | Bronze load succeeded (21,701 → 21,721 rows): its checks cover columns and row count only |
| 17:16:06 | `silver_gold` triggered by hand |
| 17:27:52 | `IsComplete "status"` failed (critical) and `NotBlank "customer_id"` (warning) written to `_dq_results`; 10 rows quarantined |
| 17:29:13 | Glue run failed: `DataQualityError: orders batch not merged` |
| 17:29:26 | alarm `edp-beta-dq-critical` OK → ALARM |
| 17:30:03 | `[HIGH] Glue job edp-beta-silver-load failed (permanent: no retry)` published to SNS |
| 17:30:25 | `[MEDIUM] Airflow task failed after retries: silver_gold.silver_orders`; `dbt_build` skipped (`upstream_failed`) |
| 17:42:18 | run finished (the other six Silver loads succeeded) |
| 17:42:36 | fix landed: a delete (`Op=D`) for each of the 20 ids |
| 17:47:26 | Bronze load of the fix succeeded |
| 18:02:21 | `silver_orders` succeeded |
| 18:26:40 | Gold views switched to the new build (PASS 182, WARN 3, ERROR 0) |
| 18:33 | verified: counts, distinct keys, checksums and Gold revenue equal to before |

## Impact
- Bad data in Silver or Gold: none.
- Gold was not rebuilt from 17:30 to 18:26: readers saw the last good numbers.
- Bronze holds the 20 bad rows and the 20 deletes (removed in the drill's clean-up).

## Detection
Silver rule 8 (`orders.status` not null), 17 minutes after the file landed. SNS reports 3 messages delivered between 17:25 and 17:35. Receipt in a mailbox was not checked.

## Root cause
The file had status code `Z`, which `status_map` does not know, so `status` became NULL.

## Fix
Delete rows through the same landing path; Silver keeps the latest version per key. Replacing or removing the file would not have helped: Silver would keep reading the rows from Bronze for 30 days.

## What went well
- The batch was rejected as a whole, before the MERGE; Gold stayed on the good build.
- Quarantine named the 10 keys and the reason.

## What went badly
- **Rule 3 (money ≥ 0) cannot fire.** A negative amount sets `_is_valid = false` and `IsNonNegative` checks only valid rows. The 10 negative totals were not named anywhere; without the status problem they would have been merged. (Fixed the same day: rule 3 now checks every row that will be written.)
- Bronze took the file: it does not check values (by design).
- Recovery took 44 minutes from the fix to Gold: the laptop's Airflow runs one task at a time.
- Nothing starts `silver_gold` after a single source is re-run.

## The other three breaks
| Break | Result |
|---|---|
| Same load twice | nothing doubled; only the `silver.orders` snapshot id changed |
| `ord_sts_cd` renamed to `status` | Bronze refused and quarantined the file; fixed by replacing it |
| Glue role denied `s3:GetObject` on orders landing | no retry, alert at once, but classified `schema_change` (`PATH_NOT_FOUND`); restored and re-run |

## Follow-ups (1 and 3 done the same day; the others are not)
1. Run `IsNonNegative` on the written rows, like rules 5 and 8, with a test that a negative amount stops the batch.
2. Confirm that the alert mail arrives; if not, fix the subscription.
3. Classify `PATH_NOT_FOUND` on an existing landing file as a possible permission problem.
4. The role `edp-beta-glue-role` and the job `edp-beta-bronze-load` are missing `project` / `stage` tags (stack drift that predates the drill); re-apply them through CDK.
5. Consider an Airflow executor that runs the four Silver loads in parallel.
