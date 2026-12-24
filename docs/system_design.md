# System design

The whole platform on one page, then the walk-through in the order I would say it, then what changes at 10 times the volume. Details: `docs/design.md`; decisions: `docs/decisions/`; what changes at scale: the "At production scale" blocks below.

## Diagram

```mermaid
flowchart LR
  subgraph SRC[Sources]
    PG[("RDS PostgreSQL<br/>orders, payments, products")]
    MY[("RDS MySQL<br/>customers, returns")]
    DDB[("DynamoDB<br/>carts, order_status, sessions")]
    APP["Funnel events<br/>(generator)"]
  end
  subgraph CDC[Change capture]
    DMS["AWS DMS<br/>full load + CDC"]
    STR["DynamoDB Streams<br/>+ Lambda"]
    KFK["Kafka (local)"]
  end
  LAND[["S3 landing"]]
  BR[["Bronze (Iceberg)<br/>append, batch log"]]
  SI[["Silver (Iceberg)<br/>MERGE, one row per key"]]
  GO[["Gold (Iceberg)<br/>dbt on Athena, blue-green"]]
  PG --> DMS
  MY --> DMS
  DDB --> STR
  DMS --> LAND
  STR --> LAND
  LAND -->|Glue PySpark, one config per source| BR
  BR -->|Glue Spark + Deequ| SI
  SI -->|dbt build + tests| GO
  APP --> KFK --> FL["Flink SQL (local)"]
  FL --> BR
  FL --> LFW["forwarder + Lambda"] --> DY[("DynamoDB funnel-live<br/>+ conversion alarm")]
  GO --> DASH["Dashboards<br/>(Athena SQL)"]
  SI --> FEAT["Daily feature tables (Glue)"] --> ML["Training set +<br/>reorder model"]
  SI --> META["Nova drafts -> human review<br/>-> Glue Catalog text"]
  GO --> META
  META --> EMB["Titan embeddings"] --> OS["OpenSearch<br/>(created on demand)"] --> SRCH["Metadata search (RAG)"]
  GO --> MASK["Masked agent views"] --> T2S["Text-to-SQL agent<br/>(Nova Pro, guard, Athena)"]

  subgraph X[Across every layer]
    ORC["Airflow schedules;<br/>Step Functions retries"]
    DQ["DQ: Glue DQ + Python (Bronze),<br/>Deequ (Silver), dbt tests (Gold)"]
    CI["GitHub Actions: tests, CDK synth,<br/>eval gate; OIDC deploys"]
    MON["CloudWatch alarms + EventBridge<br/>-> SNS email; weekly drift +<br/>search recall check"]
    SEC["IAM roles per job, hashed ids,<br/>PII only in Silver customers"]
    COST["Flex workers, short-lived resources,<br/>workload cost tag"]
  end
```

## Walk-through (about one page, in interview order)

1. **The business need.** Finance, marketing and operations need yesterday's numbers by 8 a.m., with one definition of revenue (`docs/design.md` section 1). Data scientists need point-in-time features. People want to ask questions in plain English without seeing PII.
2. **Sources and capture.** Relational changes come through DMS (full load, then CDC); DynamoDB changes through Streams and a Lambda. Both write files to S3 landing with the operation and change time. A change sequence number breaks ties inside one commit (found the hard way: `docs/numbers/legacy-migration.md`).
3. **Bronze.** One Glue job, one JSON config per source. Append only, each file recorded in a batch log, so a rerun adds nothing. A batch with a wrong schema or no rows stops before the append.
4. **Silver.** Latest version per key by change time, then MERGE (insert, update, delete), the last 30 days reprocessed because refunds and returns change past days. Deequ runs before and after the MERGE; a critical rule stops the write and quarantines rows.
5. **Gold.** dbt on Athena builds into the colour that is not live and switches the views only if every test passes, so a bad night leaves yesterday's numbers in place.
6. **Orchestration and failure.** Airflow runs the chain on dataset triggers. Every Glue load goes through a Step Functions machine that classifies a failure: transient is retried with backoff, permanent sends one `[HIGH]` email. Measured: failure to green in 5 min 14 s without a person (`docs/numbers/p4-recovery.md`).
7. **Consumers.** Dashboards query Gold. Daily features feed a training set with a leakage check. Table descriptions are drafted by Nova, reviewed by a person, published to the catalog and embedded for search. The Text-to-SQL agent sees masked copies only, under a role limited to 100 MB per query, and a CI gate scores 95 questions when its code changes.
8. **Streaming.** The funnel needs minutes, not next morning: Kafka, Flink (2-minute watermark, dedupe by event id), DynamoDB and an alarm on mobile checkout-to-order. The batch number stays the official daily figure (the parallel run missed the 0.5% bar: `docs/numbers/p5-parallel-run.md`).
9. **Operations.** Three stages by naming and tags, beta from the laptop, gamma and prod only through GitHub Actions with OIDC. Stop or delete anything billed by the hour.

> **At production scale**
> 1. **This build:** synthetic data, 7 order days (30 Sep to 6 Oct 2026), 11,045 orders, 26,213 order lines, 8,129 customers; one engineer; Airflow in Docker; Kafka and Flink on the laptop.
> 2. **At 100× volume or with a team:** years of history and multi-TB tables; EMR instead of Glue, Redshift next to the lake for serving, MWAA, Kinesis or MSK with Managed Flink, one AWS account per stage, a team with on-call.
> 3. **Downstream:** nightly compute is planned in cluster-hours, not single 2-DPU runs; layout and compaction decide runtime; alerts go to a pager with severities; accuracy claims need hundreds of labelled pairs.
> 4. **Earlier decisions that would change:** full Gold rebuild each night (incremental by partition instead), one account with stage prefixes (ADR 0001), a search domain created on demand (persistent cluster), Gold as the only serving store (a warehouse for heavy dashboards, ADR 0006).

## Twist: what changes at 10 times the volume

About 20,000 orders a day instead of 2,000. Figures below are estimates from this repo's measurements unless marked measured.

| Area | What changes | Why (numbers) |
|---|---|---|
| Silver DQ volume rule | **Breaks first: it would warn on every run.** `config/silver/orders.json` warns above 2,500 and fails below 1,000 orders a day | 20,000 is 8 times the warning ceiling. Replace fixed counts with a band against the trailing 7-day median |
| Glue Bronze / Silver | Same job, still 2 x G.1X | Median run 112 s (Bronze) and 154 s (Silver), much of it start-up; a 20-million-order copy (about 1,800 times today) joined in 209 s on 2 workers (measured, `docs/numbers/p5-baseline.md`) |
| Spark settings | Set shuffle partitions explicitly | Glue's default of 4 partitions spilled 16 GB on the big copy; 800 partitions with AQE removed the spill and cut Spark time 21% (measured) |
| Table layout | Partition by month, not day, until a day is big enough; keep daily compaction | Daily files of 240 KB made a scan 2.7 times slower than monthly (measured: orders read 48.6 s against 18.1 s) |
| Gold build | Move the large facts from full rebuild to incremental by date partition | Full rebuild grows with history, not with the day. At 10 times the daily volume and months of history it is the first thing to outgrow the 05:00 to 07:30 window |
| Athena limits | Raise the dbt workgroup's 1 GB per-query limit; check the agent's 100 MB limit | Per-query scans grow with history; the guard rails were sized for today's tables |
| Parallel loads | Needed: LocalExecutor or MWAA | The laptop's SequentialExecutor ran 7 Silver loads one after another, 29.7 min (measured) |
| DynamoDB capture | Watch stream Lambda errors and iterator age; raise batch size | Writes grow 10 times (day 0 was 59,948 changes across the sources) |
| Funnel | Kafka partitions up from 3, Flink parallelism with it, RocksDB if state outgrows the heap | The DynamoDB write rate hardly changes: it follows windows and groups, not events |
| Cost | Glue cost grows far less than 10 times; Athena and streaming grow about with bytes and events | Estimate: a night is about $0.41 of Glue today (`docs/cost.md`) and start-up time dominates it |
| Unchanged | Medallion flow, idempotent batch log, MERGE by key, fail-closed Gold, review-before-publish | These do not depend on size |

> **At production scale**
> 1. **This build:** the 10 times case is reasoning from a 20-million-order copy and a 2,000-order day; it was not run end to end.
> 2. **At 100× volume or with a team:** 10 times of an already multi-TB estate: capacity planning, autoscaling EMR with Spot, Redshift workload management.
> 3. **Downstream:** a load test on production-shaped data before the change, and a budget line for it.
> 4. **Earlier decisions that would change:** Flex execution for the nightly loads (queue time could break the 7:30 deadline, so Standard for the critical path), fixed-count DQ thresholds, one nightly batch instead of micro-batches.
