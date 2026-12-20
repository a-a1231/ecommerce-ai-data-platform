# 0004: AWS DMS for relational change capture (over Debezium)

- **Status:** Accepted
- **Date:** 2026-12-19 (records the choice made in Project 1)

## Context
Orders, payments and products live in PostgreSQL, customers and returns in MySQL. Changes must reach S3 as files, with the operation and a change time.

## Decision
DMS full load plus CDC to S3 Parquet, with the change sequence (`AR_H_CHANGE_SEQ`) kept as `_seq`. DynamoDB tables use Streams and a Lambda instead.

## Alternatives considered
- **Debezium on Kafka Connect:** open source, lower latency, richer events. It needs a Kafka cluster and Connect workers kept running; MSK is not available on this Free-plan account (the API answers `SubscriptionRequired`) and a laptop cluster cannot reach the private databases reliably.
- **Nightly snapshot queries:** misses deletes and intermediate updates.

## Consequences
- Easier: managed, writes Parquet directly, no cluster to run; the instance is deleted after each session, so it costs hours, not months.
- Harder: changes in one transaction share a commit timestamp. The first parallel check with the legacy extract failed on 152 keys per table until `_seq` was added (`docs/numbers/legacy-migration.md`). The tasks were created by hand, not in CDK.
- Risk accepted: capture runs only during sessions.

## At production scale I'd
Use whichever the database team already operates: DMS for a migration or a simple lake feed, Debezium on MSK where other consumers need the change stream. Either way, capture runs all the time from a replica, with lag alarms and a documented reload.

> **At production scale**
> 1. **This build:** one small DMS instance, tens of thousands of changes per loaded day, stopped between sessions.
> 2. **At 100× volume or with a team:** always-on capture from production databases and replicas, many tables, schema changes every week.
> 3. **Downstream:** lag alarms page someone; a schema registry or contract is required; reloads are planned events.
> 4. **Earlier decisions that would change:** hand-made DMS tasks (infrastructure as code), Parquet files as the only interface (a change stream other teams can subscribe to).
