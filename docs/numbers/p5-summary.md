# P5 summary: one table for Day 9 (13 Dec 2026, beta)

Built from [p5-baseline.md](p5-baseline.md) and [p5-tuning.md](p5-tuning.md). Every Glue job is G.1X x 2 (2 DPU). Cost = DPU-seconds / 3600 x price per DPU-hour ($0.44 Standard, $0.29 Flex). "Runtime" is the Glue run time; Spark time (application start to end in the event log) is given where Glue's start-up noise (28 to 91 s) would hide the change. One run per cell, so a difference under about 10 s is not a finding.

| # | Change | What it targets | Runtime before | Runtime after | Cost before | Cost after |
|---|---|---|---|---|---|---|
| 0 | Baseline join (orders x order_items x products, daily revenue by category) | reference, nothing tuned | 209 s (Spark 161 s) | | $0.0512 | |
| 1 | `aqe`: 800 shuffle partitions, 32 MB advisory size | spill in the join stage (Glue sets 4 partitions) | 209 s (Spark 161 s) | 166 s (Spark 127 s) | $0.0512 | $0.0406 |
| 2 | `nobroadcast`: broadcast joins off | does broadcasting the 2,000-row products table matter | 209 s (Spark 161 s) | 262 s (Spark 217 s) | $0.0512 | $0.0642 (worse) |
| 3 | `skew_aqe`: AQE skew join on (against `skew_off`) | busy customer with 20% of the orders | 117 s (Spark 87.7 s) | 105 s (Spark 75.7 s) | $0.0287 | $0.0257 |
| 4 | `perf.orders` partitioned by month instead of day (1,816 files to 64), measured as the baseline join before and after | over-partitioning: one 240 KB file per day | 224 s (Spark 160.9 s; orders-read stage 48.6 s, 57 tasks) | 161 s (Spark 123.5 s; orders-read stage 18.1 s, 4 tasks) | $0.0549 | $0.0395 (the one-time rewrite itself: 246 s, $0.0603) |
| 5 | Flex execution class on the nightly Bronze, Silver, maintenance jobs | price per DPU-hour | | | $0.44 per DPU-hour | $0.29 per DPU-hour (-34%) |
| 6 | Parallel Silver (4 runs at a time) | chain time of the nightly Bronze, then `silver_gold` | 24 min (Day 5) | TBD | TBD | TBD |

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
5. Flex cuts the price per DPU-hour by 34%; whether the nightly chain still finishes in time with Flex start delays and 4 Silver loads at once is the Task 5 measurement below.

## Task 5: Flex and parallel Silver

TBD: filled in after the nightly chain on beta finishes.
