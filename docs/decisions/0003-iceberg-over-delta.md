# 0003: Apache Iceberg as the table format (over Delta Lake)

- **Status:** Accepted
- **Date:** 2026-12-19 (records the choice made at the start of the build)

## Context
The lakehouse needs MERGE (update and delete from CDC), snapshots for safe reruns, and one format that Glue writes and Athena reads and writes.

## Decision
Iceberg for Bronze, Silver, Gold, features and monitoring tables.

## Alternatives considered
- **Delta Lake:** strong with Spark, and the natural choice on Databricks. Athena reads it but does not write it, so dbt on Athena could not build Gold in Delta.
- **Hudi:** made for heavy upserts; more settings to manage than this needs.
- **Plain Parquet:** no MERGE and no atomic commit.

## Consequences
- Easier: MERGE in Spark and dbt, hidden partitioning, time travel (used to rebuild a training set exactly), all-or-nothing commits (a failed write leaves the last snapshot).
- Harder: many small files need compaction (a daily maintenance job); snapshot expiry has to be managed; a rewrite of a table drops catalog descriptions, so the pipeline writes them back.
- Measured: daily partitions of 240 KB files made a scan far slower than monthly ones (`docs/numbers/p5-tuning.md`).

## At production scale I'd
Keep Iceberg where several engines share the tables (EMR, Athena, Redshift), run compaction and expiry as a platform service, and pick Delta only if Databricks were the main engine.

> **At production scale**
> 1. **This build:** a few thousand rows per table (about 20 million in the one performance copy), one engineer running maintenance.
> 2. **At 100× volume or with a team:** multi-TB tables, many writing and reading engines.
> 3. **Downstream:** compaction, sort order and partition design become scheduled, monitored work with their own compute.
> 4. **Earlier decisions that would change:** daily partitioning on small tables (partition by what the queries filter on and file size); one maintenance job for all tables (per-table schedules).
