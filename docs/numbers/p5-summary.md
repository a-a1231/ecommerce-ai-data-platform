# P5 summary: one table for Day 9 (13 Dec 2026, beta)

Built from [p5-baseline.md](p5-baseline.md) and [p5-tuning.md](p5-tuning.md). Every Glue job is G.1X x 2 (2 DPU). Cost = DPU-seconds / 3600 x price per DPU-hour ($0.44 Standard, $0.29 Flex). "Runtime" is the Glue run time; Spark time (application start to end in the event log) is given where Glue's start-up noise (28 to 91 s) would hide the change. One run per cell, so a difference under about 10 s is not a finding.

| # | Change | What it targets | Runtime before | Runtime after | Cost before | Cost after |
|---|---|---|---|---|---|---|
| 0 | Baseline join (orders x order_items x products, daily revenue by category) | reference, nothing tuned | 209 s (Spark 161 s) | | $0.0512 | |
| 1 | `aqe`: 800 shuffle partitions, 32 MB advisory size | spill in the join stage (Glue sets 4 partitions) | 209 s (Spark 161 s) | 166 s (Spark 127 s) | $0.0512 | $0.0406 |
| 2 | `nobroadcast`: broadcast joins off | does broadcasting the 2,000-row products table matter | 209 s (Spark 161 s) | 262 s (Spark 217 s) | $0.0512 | $0.0642 (worse) |
| 3 | `skew_aqe`: AQE skew join on (against `skew_off`) | busy customer with 20% of the orders | 117 s (Spark 87.7 s) | 105 s (Spark 75.7 s) | $0.0287 | $0.0257 |
| 4 | `perf.orders` partitioned by month instead of day (1,816 files to 64), measured as the baseline join before and after | over-partitioning: one 240 KB file per day | 224 s (Spark 160.9 s; orders-read stage 48.6 s, 57 tasks) | 161 s (Spark 123.5 s; orders-read stage 18.1 s, 4 tasks) | $0.0549 | $0.0395 (the one-time rewrite itself: 246 s, $0.0603) |
| 5 | Flex execution class on the nightly Bronze, Silver, maintenance jobs | price per DPU-hour | not measured on Standard the same day | 12 Flex runs: 4 to 14 s between start and execution, no visible delay (see Task 5) | $0.44 per DPU-hour | $0.29 per DPU-hour (-34%); the 9 runs of the chain cost $0.1891 (Standard price for the same DPU-seconds: $0.2869) |
| 6 | Parallel Silver (4 runs at a time) | chain time of the nightly Bronze, then `silver_gold` | 24 min (Day 5, as given) | **not shown: the loads ran one at a time** (`silver_gold` 37.2 min; Silver loads 29.7 min) | | |

Notes on the rows:

- Rows 1 and 2 share row 0 as their before. Row 4's before is a rerun of the baseline made the same day (224 s, not the first 209 s), so the pair is measured under the same conditions.
- Row 1 also took the spill from 16.1 GB memory / 2.65 GB disk to zero. Row 4 did not touch that spill; it is the same 2.65 GB in both runs.
- Row 3: the skew is mild in bytes (hot partition 23.6 MB against a 16.9 MB median), and the scan of orders (40 to 55 s) dominates every skew variant. Salting (90 s Spark, $0.0390) and a broadcast hint (77 s, $0.0368) were not better than AQE.
- Row 5 is a price, not a measurement of a run: $0.29 is the Flex rate in the AWS price list for us-east-1 (`USE1-ETL-Flex-DPU-Hour`), $0.44 the Standard rate (`USE1-ETL-DPU-Hour`). On the last normal Bronze day (0.5244 DPU-hours for the 9 sources) that is $0.2308 against $0.1521 if the runtimes stay the same. Flex runs may start later and run longer; the measured delay is in the Task 5 section.
- Dynamic partition pruning (not in the table: no gain). The int flag makes Spark plan it, but Iceberg read all 1,816 files in both runs; see p5-tuning.md.

## What I can say

1. Fixing spill was the best Spark setting: 800 shuffle partitions took the join stage from 4 tasks with 16 GB of memory spill to 100 tasks with none, and the run was 21% faster and $0.0106 cheaper.
2. Layout beat settings: moving `perf.orders` from daily to monthly partitions cut the orders read from 48.6 s to 18.1 s and the run from 224 s to 161 s, with no query change.
3. Broadcast and DPP are worth keeping as defaults but did not need tuning here: turning the products broadcast off made the run 35% slower, and DPP pruned no files on Iceberg.
4. AQE skew join helped (Spark 87.7 s to 75.7 s) but the skew was mild; salting added work for no gain. These are single runs.
5. Flex cuts the price per DPU-hour by 34% and showed no start delay in 12 runs, but the parallel Silver speed-up is not measured: the local Airflow ran the loads one at a time (see Task 5).

## Task 5: Flex and parallel Silver (run 14 Dec 01:25 to 02:22 UTC, 13 Dec 20:25 to 21:22 local)

What changed (PR #53, #54): `edp-beta-bronze-load`, `silver-load`, `maintenance` run `FLEX` on 2 x G.1X; `silver-load` allows 4 concurrent runs; `silver_gold` has the 7 Silver loads side by side in a pool of 4 slots, then `dbt_build` only if all 7 passed. The chain below ran after that was deployed and the DAG change was picked up by Airflow.

**The loads ran one at a time, not in parallel.** The local Airflow runs `SequentialExecutor` on sqlite (`airflow standalone`), which runs one task at a time whatever the pool and the DAG say. The Silver tasks started each after the previous one ended (table below). MWAA would run them in parallel. The DAG shape, the pool (4 slots), the job's 4 concurrent runs and the checker are in place and tested (`tests/test_silver_parallel.py`, `ci/check_dags.py` in CI), but the speed-up from parallel Silver is **not measured**. Running it locally needs `LocalExecutor` on Postgres.

Two earlier problems on the way (both fixed, neither is a Flex effect): the deferrable wait failed in the Triggerer on the laptop's `aws login` session (fixed in #54: `glue_run` polls with boto3), and unpausing fired catch-up runs on top of my manual triggers, so most Bronze executions of the first attempt ended FAILED after the 14 minutes of busy-job retries.

### Runs (Glue times in local time, UTC-5)

Bronze (rerun of the two sources that had not loaded) and `silver_gold`:

| Run | Start | End | Glue time | DPU-s | Cost at Flex ($0.29) | Standard price for the same DPU-s ($0.44) |
|---|---|---|---|---|---|---|
| Bronze carts | 20:25:56 | 20:29:04 | 176 s | 246 | $0.0198 | $0.0301 |
| Bronze sessions | 20:40:18 | 20:43:44 | 194 s | 266 | $0.0214 | $0.0325 |
| Silver customers | 20:44:56 | 20:48:09 | 185 s | 269 | $0.0217 | $0.0329 |
| Silver order_items | 20:49:31 | 20:52:24 | 165 s | 250 | $0.0201 | $0.0306 |
| Silver order_status | 20:52:36 | 20:55:20 | 160 s | 241 | $0.0194 | $0.0295 |
| Silver orders | 20:56:13 | 20:59:31 | 190 s | 291 | $0.0234 | $0.0356 |
| Silver payments | 21:03:56 | 21:07:24 | 193 s | 277 | $0.0223 | $0.0339 |
| Silver products | 21:08:35 | 21:11:31 | 163 s | 255 | $0.0205 | $0.0312 |
| Silver returns_refunds | 21:11:38 | 21:14:23 | 161 s | 252 | $0.0203 | $0.0308 |
| **9 runs** | | | | **2,347** | **$0.1891** | **$0.2869** |

dbt build runs on Athena (not Glue): 7.3 min, no DPU-seconds.

### Overlap (the Silver tasks as Airflow ran them, UTC)

| Task | Start | End |
|---|---|---|
| silver_customers | 01:44:55 | 01:49:27 |
| silver_order_items | 01:49:31 | 01:52:32 |
| silver_order_status | 01:52:35 | 01:56:09 |
| silver_orders | 01:56:12 | 02:00:44 |
| silver_payments | 02:03:56 | 02:08:29 |
| silver_products | 02:08:34 | 02:11:35 |
| silver_returns_refunds | 02:11:38 | 02:14:39 |
| dbt_build | 02:14:44 | 02:22:01 |

No two Silver tasks overlap. There is a 3 min 12 s gap between `silver_orders` and `silver_payments` that I did not explain (no Glue activity in it).

### Chain time against Day 5 (24 min)

- `silver_gold`: 01:44:53 to 02:22:05 = **37.2 min** (7 Silver loads 29.7 min including the gap, dbt 7.3 min).
- The Day 5 figure of 24 min is the number you gave me; I do not have its breakdown (which sources, whether dbt was included, the Silver tables then), so the two are **not a like-for-like comparison**. The run was sequential, so it cannot show what parallel Silver would save.
- From the first trigger of the two Bronze reruns (01:25:46) to the end of dbt: 56.3 min, with the Bronze reruns waiting for each other in the 1-slot pool.

### Flex start delay

Glue gives no queue time for a Flex run. I used the time between a run's `StartedOn` and its end, minus `ExecutionTime`: **4 to 14 s per run** (median about 8 s) over the 12 Flex runs of the night. A Standard run of Silver `orders` on 12 Dec had 8 s. Airflow's task start to the Glue `StartedOn` was about 1 to 2 s. So no Flex wait showed at this size and time of day; Flex can wait much longer when capacity is short, and 12 runs on one evening do not say how often. Nothing was measured on Standard the same day, so there is no same-day runtime comparison either.

### What this does and does not say

- Flex saves 34% of the DPU cost, as priced: $0.1891 against $0.2869 for these 9 runs, about $0.098 a night on this chain.
- Parallel Silver: **not measured**. Expected on MWAA: the 7 loads in two waves of 4 and 3 instead of 29.7 min in a row; that is an expectation, not a result.
