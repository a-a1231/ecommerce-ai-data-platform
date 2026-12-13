# P5 baseline: what the jobs cost and take today (13 Dec 2026, beta)

Measure only, nothing tuned. Every Glue job is `G.1X` x 2 workers (2 DPU). Cost = DPU-hours x $0.44, where DPU-hours = `DPUSeconds` of the Glue run / 3600 (read from `get-job-run`). Glue times in the tables are local (UTC-5).

## 1. Cost tag `workload`

| Resource | `workload` |
|---|---|
| Glue job `edp-beta-bronze-load` | `bronze` |
| Glue job `edp-beta-silver-load` | `silver` |
| Step Functions `edp-<stage>-glue-run` (the auto-retry machine) | `recovery` |
| Glue jobs `edp-beta-perf-build`, `edp-beta-perf-join` (this task, beta only) | `perf` |

- `perf` is a value beyond the five asked for, so the perf runs do not land on `silver`.
- Nothing carries `gold` or `backfill` yet. Gold is dbt on Athena (no Glue job or machine to tag). Backfills run the same `silver-load` job with `--backfill_day`, so their cost shows under `silver`; a tag is per resource, not per run.
- The nightly loads now start through `glue-run`, but the DPU cost is on the job (`bronze`/`silver`). The machine's own cost (state transitions) is tiny.

**Activate it in the console (once):** Billing and Cost Management > left menu **Cost allocation tags** > tab **User-defined cost allocation tags** > tick **workload** > **Activate**. The key is listed only after a tagged resource exists (the deploy did that), so if it is missing, wait a few hours and refresh. Activation is not retroactive, and the tag shows in Cost Explorer (Group by > Tag > workload) up to 24 hours later.

## 2. Spark UI

`--enable-spark-ui true` and `--spark-event-logs-path s3://edp-beta-<layer>-<account>/_spark-logs/<job name>/` on both load jobs and both perf jobs (Bronze logs in the Bronze bucket, the others in the Silver bucket; the roles already write there). Applies to runs started after the beta deploy. The event-log folders are not cleaned up yet; they are small for the load jobs.

## 3. Perf copy `edp_beta_perf`

Built by `glue/perf_build.py` (job `edp-beta-perf-build`) from Silver: every row copied 1,811 times, ids + k x 100,000, timestamps k days earlier. Iceberg, files under `s3://edp-beta-silver-<account>/_perf/`.

| Table | Rows | Files / size | Partitioning |
|---|---|---|---|
| `orders` | 20,002,495 (all distinct `order_id`) | 1,816 files, 436 MB | `days(order_ts)`, 1,816 days, like Silver |
| `order_items` | 47,471,743 | 1 file, 265 MB | none, like Silver |

- Busy customer `C9999999`: 4,000,641 orders = 20.0% of `orders`.
- Silver is small (11,045 orders, 26,213 items), so the copy is about 1,811x.

| Run | Result | Time | DPU-hours | Cost |
|---|---|---|---|---|
| build, `--copies 10` (smallest test first) | ok, 110,450 orders, busy share 20.0% | 102 s | 0.0569 | $0.0251 |
| build, `--copies 1811` | tables complete; the job failed on its last line (an extra busy-customer count, `Timeout waiting for connection from pool`). That count was removed from the script and the busy share was checked in Athena | 558 s | 0.3103 | $0.1365 |

## 4. Baseline runs

### Perf join (orders x order_items x products, daily revenue by category)

`glue/perf_join.py`, plain Spark SQL, no hints, default Spark config. Output: `edp_beta_perf.daily_revenue_by_category`, 14,528 rows (orders 41,770,715 across the groups, revenue 2,300,617,776.59).

| Run | Result | Time | DPU-hours | Cost |
|---|---|---|---|---|
| first attempt | **failed**: `Timeout waiting for connection from pool` (Iceberg S3 client, default 50 connections) | 400 s | 0.2225 | $0.0979 |
| **baseline** (client pool raised to 500, the only change; a harness fix, not tuning) | SUCCEEDED | **209 s** | **0.1164** | **$0.0512** |

- Run id of the baseline: `jr_a75981e5ea82a16efe2457434742189a1785c1b58fd960f73d5593e40c010e4b`. Spark UI: Glue console > ETL jobs > `edp-beta-perf-join` > Runs > that run > **Spark UI** tab.
- Finding: out of the box the 20M-row tables do not read on the default S3 connection pool. The same setting is not set in the Bronze or Silver jobs; they have not hit it at their sizes.

### Last normal runs (SUCCEEDED, not a backfill day, not a test table)

Bronze `edp-beta-bronze-load` (one run per source):

| Source | Started | Time (s) | DPU-hours | Cost |
|---|---|---|---|---|
| accounts | 2026-12-07 20:01 | 97 | 0.0539 | $0.0237 |
| carts | 2026-12-06 17:51 | 111 | 0.0617 | $0.0271 |
| catalog | 2026-12-07 20:04 | 98 | 0.0544 | $0.0240 |
| order_status | 2026-12-11 16:19 | 104 | 0.0581 | $0.0255 |
| orders | 2026-12-12 19:09 | 99 | 0.0550 | $0.0242 |
| payments | 2026-12-11 16:22 | 107 | 0.0597 | $0.0263 |
| returns | 2026-12-12 17:22 | 113 | 0.0628 | $0.0276 |
| sessions | 2026-12-06 17:57 | 147 | 0.0819 | $0.0361 |
| wishlists | 2026-12-07 20:25 | 66 | 0.0369 | $0.0163 |
| **all 9** | | | **0.5244** | **$0.2308** |

Silver `edp-beta-silver-load` (one run per table):

| Table | Started | Time (s) | DPU-hours | Cost |
|---|---|---|---|---|
| customers | 2026-12-12 11:03 | 154 | 0.0856 | $0.0376 |
| order_items | 2026-12-12 11:07 | 195 | 0.1083 | $0.0477 |
| order_status | 2026-12-12 11:12 | 132 | 0.0736 | $0.0324 |
| orders | 2026-12-12 18:54 | 170 | 0.0947 | $0.0417 |
| payments | 2026-12-12 11:20 | 129 | 0.0719 | $0.0317 |
| products | 2026-12-12 11:24 | 154 | 0.0858 | $0.0378 |
| returns_refunds | 2026-12-12 11:28 | 183 | 0.1017 | $0.0447 |
| **all 7** | | | **0.6217** | **$0.2735** |

Every load, whatever its size (about 11k orders), takes 1.1 to 3.3 minutes; most of that is Glue start-up and Spark, not data. The perf join on 67M rows took 3.5 minutes, so the daily loads are mostly fixed overhead.

### dbt build (Gold)

dbt runs on Athena, not Glue, so there are no DPU-hours. From the Athena history of workgroup `edp-beta-dbt`, the last full build (12 Dec, started 15:47:46 local):

| | |
|---|---|
| Wall time, first to last query | 558 s (9 min 18 s) |
| Queries | 218: 28 models, 146 tests, the rest snapshots and switch/housekeeping |
| Data scanned | 5,395,941 bytes (5.4 MB) |
| Athena cost | about $0.01: Athena bills at least 10 MB per query, so 218 x 10 MB = 2.1 GB at $5/TB. The 5.4 MB actually scanned would be $0.00003 |

The time is made of many small queries one after another, not of scanned data. The older `dbt/target/run_results.json` on the laptop (11 Dec, 64 s, 23 nodes) is from a smaller run and was not used.

## 5. Athena: filter with a function on the date column

Run on `edp_beta_perf.orders` (20M rows, partitioned by `days(order_ts)`), workgroup `edp-beta-dbt`, one business day (`2026-10-03`, New York time as in `docs/design.md`), `count(*)` and `sum(total_amount)`. Silver itself is too small to show anything (a few hundred KB).

| Query (`where ...`) | Rows | Data scanned | Engine time |
|---|---|---|---|
| **`date(order_ts at time zone 'America/New_York') = date '2026-10-03'`** (the slow one) | 6,922 | **77,524,709 B (77.5 MB)** | 1,519 ms (2,949 ms on the first run) |
| same day as a range: `order_ts >= timestamp '2026-10-03 04:00:00 UTC' and order_ts < timestamp '2026-10-04 04:00:00 UTC'` | 6,922 | 74,075 B (74 KB) | 928 ms |
| `date(order_ts) = date '2026-10-03'` (UTC day) | 6,977 | 15,826 B | 634 ms |
| `cast(order_ts as date) = date '2026-10-03'` | 6,977 | 15,826 B | 845 ms |
| `date_format(order_ts, '%Y-%m-%d') = '2026-10-03'` | n/a | 77,513,412 B | 1,574 ms |
| `year(order_ts)=2026 and month(order_ts)=10 and day(order_ts)=3` | n/a | 11,842,601 B | 1,274 ms |

- Athena prunes the partitions for a plain `date(order_ts)` or `cast`, but not when the column goes through a time-zone conversion or a string format: those read every file (about 1,000x the data of the range form, same rows).
- Time is a weak signal at this size (0.6 to 3 s); the data scanned is what grows with the table, and what is billed.
- From the dbt workgroup's own history (300 queries): the largest scan was 0.6 MB, so none of the models is slow in scan terms yet.

## Alerts

Failures of `edp-<stage>-perf-*` jobs send no alert: the classifier Lambda drops them by job name before looking at the run. The Glue-failed rule is unchanged, and every other job alerts as before.

## Money so far in this task

Perf runs (build test, build, failed join, baseline join): 0.7061 DPU-hours = **$0.3107**, plus a few Athena queries (cents or less).
