# 0006: Athena to build and serve Gold (over Redshift)

- **Status:** Accepted
- **Date:** 2026-12-19 (records the choice made in Project 2)

## Context
Gold is rebuilt once a day from Silver and read by a few dashboard queries, the Text-to-SQL agent and people exploring. The data is small.

## Decision
dbt on Athena writes Gold as Iceberg tables; consumers query Athena. Workgroups cap the bytes a query may scan.

## Alternatives considered
- **Redshift Serverless:** the usual warehouse choice: faster repeated queries, better concurrency, workload management, system tables for tuning. It bills per RPU-hour while queries run and would add a load step or external tables; on this budget it buys nothing measurable.
- **Redshift provisioned:** billed by the hour even when idle.

## Consequences
- Easier: nothing to run or stop; a month of queries cost cents.
- Harder: no result tuning beyond layout and SQL; concurrency limits; query history is the only performance view.
- Because Gold is plain Iceberg, a warehouse can read it later without moving data.

## At production scale I'd
Keep Iceberg as the shared layer and add Redshift where dashboards are many and latency matters; keep Athena for ad hoc work.

> **At production scale**
> 1. **This build:** tables of thousands of rows, a handful of users, tuning from Athena query history.
> 2. **At 100× volume or with a team:** Redshift Serverless with dbt, hundreds of dashboard users, tuning from Redshift system tables and query monitoring rules.
> 3. **Downstream:** distribution and sort keys, materialized views, queues and per-team cost limits.
> 4. **Earlier decisions that would change:** one engine for both building and serving Gold; full rebuild of every model each run; the agent querying the same engine as the pipeline with no queue of its own.
