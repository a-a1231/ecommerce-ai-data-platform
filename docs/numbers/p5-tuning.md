# P5 tuning: before and after on the perf copy (13 Dec 2026, beta)

Same job, same data, one change at a time: `edp-beta-perf-join` (`glue/perf_join.py --variant ...`) on `edp_beta_perf` (20.0M orders, 47.5M order items). Always 2 x G.1X: one 4-core, 10 GB executor and the driver. Cost = DPU-hours x $0.44, DPU-hours = Glue `DPUSeconds` / 3600. Spark numbers are read from each run's Spark UI event log with `scripts/spark_eventlog_summary.py`. Baseline numbers: `docs/numbers/p5-baseline.md`.

## The table

Two different queries, so compare within a group only.

**Daily revenue by category** (orders x order_items x products, the baseline query):

| Variant | Change | Glue time | **Spark time** | DPU-h | Cost | Join stage (tasks) | Spill mem / disk | Scan tasks: orders / items | Joins in the final plan |
|---|---|---|---|---|---|---|---|---|---|
| baseline | none | 209 s | **161 s** | 0.1164 | $0.0512 | stage 5: 4 | 16.1 GB / 2.65 GB | 57 / 3 | sort-merge (orders, items), broadcast (products) |
| aqe | 800 shuffle partitions, 32 MB advisory size, `parallelismFirst=false` | 166 s | **127 s** | 0.0922 | $0.0406 | stage 5: 100 | 0 / 0 | 454 / 3 | same as baseline |
| nobroadcast | broadcast joins off (static and AQE) | 262 s | **217 s** | 0.1458 | $0.0642 | stages 5, 10, 16: 4, 4, 4 | 12.9 GB / 2.0 GB | 57 / 3 | sort-merge (orders, items), **shuffled-hash** (products) |

**Last 30 days of orders** (orders x a small date table, 301,206 orders on 30 days):

| Variant | Change | Glue time | **Spark time** | DPU-h | Cost | Orders scan tasks | Runtime filter in the plan |
|---|---|---|---|---|---|---|---|
| dpp_off | DPP off, date table filtered on `calendar_date` | 123 s | **32 s** | 0.0686 | $0.0302 | 8 | none, but the date range is already on the scan |
| dpp_on | DPP on, same query | 62 s | **34 s** | 0.0347 | $0.0153 | 8 | yes, but it prunes nothing more |
| flag_off (boolean flag) | DPP off, date table filtered on a boolean flag | 157 s | **100 s** | 0.0875 | $0.0385 | **57** (all files) | none |
| flag_on (boolean flag) | DPP on, same query | 137 s | **96 s** | 0.0764 | $0.0336 | **57** (all files) | **none: DPP did not trigger** |

Total cost of the seven runs: $0.2736 (0.6216 DPU-hours).

## Why compare Spark time, not Glue time

Glue time includes the start-up of the job and the library set-up, which has nothing to do with the query. In these runs it was 28 to 91 s on top of the Spark application: baseline 48 s, aqe 39, nobroadcast 45, dpp_off **91**, dpp_on **28**, flag_off 57, flag_on 41. So the 123 s vs 62 s Glue time (and $0.030 vs $0.015) for `dpp_off` and `dpp_on` is start-up noise: the Spark applications took 32 s and 34 s. Cost is billed on Glue time, so it carries the same noise; judge a variant by the Spark time.

## One line per variant

- **aqe, 21% faster in Spark (161 s to 127 s), $0.0512 to $0.0406, no spill.** Glue starts this job with `spark.sql.shuffle.partitions = 4` (the executor's cores), and AQE can merge shuffle partitions but never split them, so the join and aggregate stage 5 had 4 tasks that each held about 130 MB of shuffle data and spilled 16 GB. With 800 initial partitions and a 32 MB target it runs as 100 tasks of a size that fits in memory, and nothing spills. The join types did not change.
- **nobroadcast, 35% slower in Spark (161 s to 217 s), $0.0512 to $0.0642.** The 2,000-row products table is no longer broadcast, so the plan has a shuffled-hash join and two more shuffle stages (10 and 16) on the already big, already spilling data (12.9 GB memory spill). Broadcasting products is worth about 55 s and 0.03 DPU-hours here; keep the default threshold.
- **dpp_off and dpp_on, the same (32 s and 34 s).** Spark takes the `BETWEEN` on the date table and applies it to orders itself: both plans have `order_ts >= 2026-09-07 and order_ts < 2026-10-07` on the orders scan, so both read the same 8 scan tasks (a month of files, against 57 for the whole table). `dpp_on` adds a runtime filter, but there is nothing left for it to prune. The case you suspected.
- **flag_off and flag_on (boolean flag), the same (100 s and 96 s), and slower than the 30-day runs.** With only a flag on the date table, Spark cannot infer a date range, so orders is read in full (57 tasks, every file) in both runs. DPP did **not** trigger in `flag_on` (the orders scan shows `RuntimeFilters: []`), so this pair shows only that without the range, the full read costs about 3x the Spark time (96 s against 34 s).

## Why DPP did not trigger with the flag

Spark adds a runtime filter only if the filtering side has a filter it counts as selective. A bare boolean column is not one (and `flag = true` is simplified to the bare column). Checked on a local Spark 3.5.4 session with Parquet tables (not Iceberg), with the same join shape:

| Filter on the date table | Dynamic pruning in the plan |
|---|---|
| `in_window` (boolean) | no |
| `in_window = true` | no |
| `window_flag = 1` (int) | **yes** |
| `w_str = 'Y'` (string) | **yes** |

So the flag in `perf_join.py` is now an int `window_flag` filtered with `= 1`. The two runs in the table above used the boolean flag from PR #48 and are kept as measured. **The int-flag pair (`dpp_flag_off` / `dpp_flag_on` after this change) has not been run yet**; whether the Iceberg scan then prunes the orders files is not known until it is.

## Why the orders scan went from 57 to 454 tasks in aqe

The orders table is 1,816 small files (about 240 KB each, one per day). Iceberg counts every file as at least 4 MB when it packs files into scan tasks (`read.split.open-file-cost`):

| Run | Files per task | x 4 MB | Tasks |
|---|---|---|---|
| baseline | 32 | 128 MB (the default split target) | 1,816 / 32 = 57 |
| aqe | 4 | 16 MB | 1,816 / 4 = 454 |

The packing sizes match the numbers exactly. The cause is the session setting the variant changes: Iceberg sizes its scan tasks from the session's parallelism, which includes `spark.sql.shuffle.partitions`. At 4 (Glue's value) it keeps the 128 MB target; at 800 it shrinks the split to its 16 MB minimum. This is my reading of how Iceberg picks the split size; I have not re-read its source. It means `aqe` changes the scan as well as the shuffle: more, smaller tasks, and the scan stage was no faster (54 s against 49 s). The speed-up is the join stage (87 s to 43 s, no spill).

## What this says

- Glue's default of 4 shuffle partitions is the problem for any join or aggregation that shuffles more than a few hundred MB on this job size. Setting it in the job (not in the query) is the fix to carry to the real Silver and Gold jobs when they get that big; today's load jobs shuffle megabytes and would see nothing.
- 2 DPU stays the right size for this query once nothing spills; more workers were not tried.
- Dynamic partition pruning needs a join key that Spark cannot already turn into a range, and a selective non-boolean filter on the small side.

## Notes

- The Glue-failed alert does not fire for perf jobs, so a failed variant sends nothing.
- A second start right after a run can be refused with `ConcurrentRunsExceededException` for a few seconds after the run reports SUCCEEDED. This happened twice here; the runs were started again after a wait.
- The result tables were checked after the last run of each query: `daily_revenue_by_category` has the baseline totals (14,528 rows, revenue 2,300,617,776.59) and `daily_orders_last30` has 30 rows and 301,206 orders, the same as a direct query on `orders`.
- Spark time is the application's start to end in the event log. Input bytes are not in the log (Iceberg does not report them), so "files read" is the scan task count.
