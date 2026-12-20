# Cost per run

Measured from real runs unless the row says **estimate**. Prices: Glue $0.44 per DPU-hour Standard, $0.29 Flex; Athena $5 per TB with a 10 MB minimum per query. "Per month" = 30 nightly runs. Account: Free plan, so what was billed is credits, not money.

Sources: **[GR]** `get-job-runs` on beta, median of successful runs, read 19 Dec 2026 (mixes early and later data sizes) · **[P5]** `docs/numbers/p5-summary.md` and `p5-baseline.md` · **[AQ]** Athena query statistics of the two workgroups, read 19 Dec · **[D13]** reports of Day 13 (scoring and CI gate) · **[P3]** `docs/numbers/p3-accuracy-summary.md`.

## The nightly chain

All Glue jobs below are G.1X x 2 (2 DPU), Flex, unless marked.

| Job | Typical runtime | Runs per night | $ per run | $ per night | $ per month | Source |
|---|---|---:|---:|---:|---:|---|
| Bronze load | 112 s | 9 | $0.020 | $0.18 | $5.35 | [GR] |
| Silver load (with Deequ) | 154 s | 7 | $0.030 | $0.21 | $6.36 | [GR] |
| Feature build | 179 s | 1 | $0.021 | $0.02 | $0.62 | [GR] |
| Publish table text (Python shell, 0.0625 DPU) | 34 s | 1 | $0.0003 | $0.0003 | $0.01 | [GR] |
| Embed changed tables (Python shell) | 32 s | 1 | $0.0002 | $0.0002 | $0.01 | [GR] |
| Gold `dbt build` (Athena) | 7.3 min | 1 | about $0.003 (about 230 queries, 670 MB billed) | $0.003 | $0.10 | [P5] time, [AQ] bytes |
| Step Functions, Lambda, SNS, CloudWatch | seconds | | free tier | $0 | $0 | **estimate** |
| **Night total** | | | | **about $0.41** | **about $12.5** | |

One measured chain of 9 Flex Glue runs cost $0.1891 against $0.2869 at the Standard price [P5].

## Weekly, on demand, and per change

| Job | Runtime | Size | $ per run | $ per month | Source |
|---|---|---|---:|---:|---|
| Iceberg maintenance (daily when scheduled) | 246 s | G.1X x 2 | $0.060 (Standard runs) | $1.81 | [GR] |
| Metadata context (only changed tables) | 179 s | G.1X x 2 | $0.024 | $0.10 weekly, $0 when nothing changed | [GR] |
| Nova drafts for 21 tables | 93 s | Python shell + Nova Pro, 52k in / 12k out tokens | $0.080 | only changed tables | [P3] |
| Nova judge of 269 description rows | | Nova Pro, 167 calls | $0.050 | by hand | [P3] |
| Training set | 160 s | G.1X x 2 | $0.019 | by hand | [GR] |
| Reorder model training (Glue Python shell) | 23 s | 1 DPU | $0.003 | by hand | [GR] |
| Text-to-SQL, one question | seconds | Nova Pro + Athena | $0.003 to $0.006 | by use | [D13] |
| Text-to-SQL full answer key (95 questions) | about 10 min | 99 answered calls, 645k in / 7k out tokens | $0.54 Nova + under $0.01 Athena | by hand | [D13] |
| **CI eval gate, per PR that changes the agent** | 8 to 10 min | 103 to 105 calls | **$0.63 to $0.65** | 10 such PRs = about $6.4 | [D13] |
| AI monitoring, weekly (Athena, 41 Titan embeddings) | under 1 min | Airflow task + Athena | under $0.01 | $0.02 | **estimate**, `docs/monitoring.md` |
| Performance run on the 20M-order copy | 209 s | G.1X x 2 Standard | $0.051 | one-off (seven tuning runs $0.27) | [P5] |
| Search evaluation, 41 questions (Titan) | about 7 s of model calls | | under $0.01 | weekly $0.02 | **estimate** |

## Billed by the hour (the real risk)

| Resource | $ per hour | If left on for a month | Note |
|---|---:|---:|---|
| RDS db.t4g.micro (two) | about $0.016 each | about $23 for both | restarts by itself after 7 days stopped (**estimate** from list price) |
| DMS replication instance t3.small | about $0.036 | about $26 | deleted after each session (**estimate**) |
| OpenSearch t3.small.search + 10 GB | about $0.04 | about $29 | created and destroyed by workflow (**estimate**) |
| Public IPv4 address | $0.005 | $3.6 each | public access removed from both databases (**estimate**) |

Since the 20 Dec 2026 teardown none of these exist, and beta costs about $0.20 a month while idle (S3 and one ECR image, **estimate**). See [restart.md](restart.md).

## What drives the bill

- Glue is nearly all of it, and most of a small run is start-up. Fewer, larger runs would be cheaper than 16 small ones; kept as one run per table for isolation and simple retries.
- Athena is cents for the whole month to date: dbt workgroup 2,979 queries, 11.7 GB billed (about $0.06); agent workgroup 2,643 queries, 24.8 GB billed (about $0.12) [AQ].
- The CI gate is the most expensive thing per event, which is why it runs only when the agent's code, prompt or semantic files change.

> **At production scale**
> 1. **This build:** about $0.41 a night (about $12.5 a month if it ran every night), cents of Athena, $0.63 per gated PR; Airflow is run by hand, so most nights cost nothing.
> 2. **At 100× volume or with a team:** EMR clusters, Redshift and MWAA run all the time; a platform like this costs thousands to tens of thousands of dollars a month, charged back to teams.
> 3. **Downstream:** runtime and data scanned become the cost drivers instead of start-up; idle capacity matters; every team needs a budget and tags.
> 4. **Earlier decisions that would change:** 2-worker fixed clusters (autoscaling with Spot), rebuild-all Gold (incremental), a full eval on every agent PR (a sample per PR, the full set nightly).
