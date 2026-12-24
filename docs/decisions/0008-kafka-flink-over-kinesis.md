# 0008: Local Kafka and Flink for the funnel (in place of Kinesis and Managed Flink)

- **Status:** Accepted
- **Date:** 2026-12-19 (records the choice made in Project 5)

## Context
Conversion must be visible in minutes. The job needs event time, late data, deduplication and exactly-once output. Kinesis, MSK and Managed Flink are not available on this Free-plan account (`SubscriptionRequired`).

## Decision
Kafka and Flink SQL in Docker on the laptop. Output goes to a topic, a small forwarder calls a Lambda, which writes DynamoDB and one CloudWatch metric. The same job also appends raw events to Bronze under its own short-lived, table-only role.

## Alternatives considered
- **Kinesis + Managed Flink + Lambda trigger:** the managed design; not available here, and billed by the hour.
- **Kinesis + Lambda only:** simple, but windows, watermarks and dedupe would be hand-written.
- **Micro-batches with Athena:** minutes of delay and a query cost for each.

## Consequences
- Easier: real Flink semantics for free; the SQL would move to Managed Flink with small changes to connectors and credentials.
- Harder: it runs only while the laptop does; one broker, no replication; the forwarder is an extra moving part that a native trigger would replace.
- Measured: no loss and no double count across a savepoint restart and a killed TaskManager; the stream and batch daily numbers differed by more than 0.5% with 5% very late events, so the batch number stays official (`docs/funnel.md` section 13).

## At production scale I'd
Kinesis (or MSK where Kafka is already the standard), Managed Flink, a native Lambda or Firehose sink, multi-AZ, with lag and checkpoint alarms.

> **At production scale**
> 1. **This build:** about 500 events in a test run, 3 partitions, one TaskManager.
> 2. **At 100× volume or with a team:** thousands of events a second, many shards, peaks on sale days.
> 3. **Downstream:** shard and parallelism planning, RocksDB state, autoscaling, backpressure alarms, cost by the hour all month.
> 4. **Earlier decisions that would change:** HashMap state backend; a 2-minute watermark chosen on synthetic lateness; a forwarder process; no schema registry.
