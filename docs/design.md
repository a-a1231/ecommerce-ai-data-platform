# Design: ecommerce-ai-data-platform

One page for the whole platform. Decisions behind it are in `docs/decisions/`.

## 1. Business definitions (signed off with Retail Performance, 3 Dec)

| Metric | Exact definition | Unit | Counts on | Freshness |
|---|---|---|---|---|
| Revenue | Amount − discounts − refunds; no tax, shipping, cancelled or test orders | USD | Order date (restated for 30 days) | Yesterday by 8 a.m. |
| Completed orders | Delivered and not fully refunded | Orders | Delivery date | By 8 a.m. |
| Average order value | Revenue ÷ non-cancelled, non-test orders | USD per order | Order date | By 8 a.m. |
| Return rate | Items returned ≤ 30 days after delivery ÷ items delivered (exchanges and damaged count) | % of items | Delivery month (final after 30 days) | Daily |
| Conversion | % of sessions reaching each step from the previous one (view → cart → checkout → order) | % of sessions | Minute and day | ≤ 5 minutes |
| Orders last 30 days | Placed, non-cancelled orders in the 30 days before the prediction date | Count per customer | Prediction date | Nightly |
| Customer return rate 90d | Return-rate rule over the 90 days before the prediction date | % per customer | Prediction date | Nightly |

Column-level rules and the audit behind them: docs/metric-audit.md (9 Dec).

Other requirements: closed accounts lose name, email, phone and address in every layer within 30 days (orders stay under an anonymous ID); plain-English questions use exactly these definitions.

## 2. Sources (8, plus funnel events)

| Source | Engine here | CDC |
|---|---|---|
| orders, payments, products | RDS PostgreSQL (`edp-beta-postgres`, password login, logical replication on). Chosen over Express Aurora because Express Aurora is IAM-only and Postgres replication can't use IAM, so CDC needs a password login | DMS full load + CDC |
| customers, returns (+ refunds) | RDS MySQL Free tier (db.t4g.micro, binlog on) | DMS full load + CDC |
| carts, order_status, sessions | DynamoDB on-demand | Streams → Lambda; one-time Export to S3 |
| funnel events (Project 5) | Kafka in Docker | Flink job; raw events also land in S3 |

Public access to the two RDS instances was removed on 18 Dec 2026 (`PubliclyAccessible` false) to stop the public IPv4 charge. The laptop tools that connect to RDS (`generator.setup_sources`, `generator --write`, `generator.count_sources`) no longer reach it from outside the VPC; DMS uses the private address. The instances were created by hand, so this was done by hand too (not in CDK).

A generator (written by Claude Code) plays the app: 45 days, ~50k orders, ~110k order items, ~8k customers, ~2k products, ~4k returns, with switches for 5 bad-data cases (half volume, new status value, duplicate ID, empty customer_id, renamed column).

## 3. Flow

Sources → DMS / DynamoDB Streams + Lambda → **S3 landing** → one config-driven **Glue PySpark** job per source config → **Bronze** (Iceberg) → **Glue Spark** MERGE → **Silver** (Iceberg) → **dbt on Athena** + Glue → **Gold** (Iceberg) → **Athena**.
Daily run: **Airflow** (Docker) at 05:00, done by 07:30. Failures: **Step Functions** recovery, **CloudWatch / EventBridge** alarms, **SNS** email.
AI layer on Gold and the catalog: **Nova** enrichment → Glue Data Catalog; **Titan** embeddings → **OpenSearch** (Docker); **SageMaker Feature Store**; **Kafka + Flink** funnel → Lambda → DynamoDB + CloudWatch alarm; **Text-to-SQL** (Nova) on Athena through Lake Formation masked views.

## 4. Storage and names

- Buckets: `edp-<stage>-landing`, `edp-<stage>-bronze`, `edp-<stage>-silver`, `edp-<stage>-gold`.
- Glue databases (no hyphens allowed): `edp_<stage>_bronze`, `edp_<stage>_silver`, `edp_<stage>_gold`, `edp_<stage>_audit`.
- Tables: Iceberg, partitioned by date; Gold names `fact_`, `dim_`, `agg_`; every table has an owner and a description.
- Every AWS resource: name `edp-<stage>-<component>` (hyphens), tags `project=edp`, `stage`, `component`.

## 5. Incremental and idempotent loads

- **Landing:** each DMS row carries the operation (I/U/D) and change time; old landing files expire by lifecycle rule.
- **Bronze:** append only files not loaded yet; each batch ID is recorded in `edp_<stage>_audit.batches`, so a rerun loads nothing twice.
- **Silver:** latest version per key by change time, then MERGE (insert, update, delete); the last 30 days are reprocessed because refunds and returns change past days.
- **Gold:** dbt rebuilds Gold in full on every run (into the idle colour, then the views switch); facts keep one row per grain, checked every run.
- Iceberg commits are all-or-nothing, so a failed write leaves the previous snapshot intact.

## 6. Data quality

| Layer | Tool | Checks | Critical fails → |
|---|---|---|---|
| Landing → Bronze | Glue Data Quality + Python in the Bronze job | batch not empty, columns per file, freshness (warning) | stop before append (files stay for a rerun), alert |
| Bronze → Silver | Deequ (in the Glue job) | unique key, completeness, accepted status values (unknown status = critical), ranges | stop before MERGE, alert |
| Silver → Gold | dbt tests | unique, not_null, accepted_values, relationships, one row per grain | stop Gold, alert |

At Bronze (rules in docs/dq-rules.md): rule 7 (batch not empty) runs in Glue Data Quality; rule 6 (columns) is a per-file check in plain Python, because Glue DQ judges a DataFrame, not each file's schema; rule 12 (freshness) comes from the load log.

At Silver: Deequ runs in the Silver job (glue/silver_dq.py, rules in each config/silver/<table>.json). The cleaned batch is checked before the MERGE, then the table (unique key, rows per business day). Results go to `edp_<stage>_silver._dq_results`, metrics to `_dq_metrics/` in the Silver bucket. The jars and the PyDeequ wheel are vendored in `vendor/` with checksums.

Warnings publish and alert. Each of the 5 injected problems must be caught at the right layer.

## 7. Data model

- **Bronze:** one table per source, source columns + `_source`, `_op`, `_change_ts`, `_load_ts`, `_batch_id`.
- **Silver:** current-state tables: orders, order_items, payments, products, customers, returns, refunds, carts, order_status, sessions.
- **Gold:** `fact_orders` (one row per order), `fact_returns` (one row per returned item), `fact_payments` (one row per payment), `dim_customer` (SCD2 on address and segment), `dim_product`, `dim_date`, `agg_daily_sales_by_category`.
- **Feature groups:** customer (order_count_30d, avg_order_value_90d, return_rate_90d, days_since_last_order), product (product_return_rate_90d).
- **PII:** name, email, phone, address only in Silver `customers` and Gold `dim_customer`; Text-to-SQL sees masked views only.

## 8. Deployment

AWS CDK (Python), one stack set per stage: beta from the laptop; gamma and prod only through GitHub Actions with OIDC (no stored keys), prod after approval. See ADR 0001 and 0002.

## 9. Cost (credits: $200; working budget $120, $80 kept in reserve)

Credits are spent where they make the build more real: longer CDC runs, a bigger test dataset, managed services when the Free plan allows them. The $80 reserve is never planned: if credits reach $0 the Free plan account closes and everything in it is deleted.

| Phase | Main cost | Estimate |
|---|---|---|
| Sources (1.8) | RDS PostgreSQL and RDS MySQL hours | $5 |
| Project 1 | DMS running through the CDC days, Glue runs | $15 |
| Platform 1 | CI only, tiny CDK resources in 3 stages | $3 |
| Project 2 + Platforms 2–3 | Glue Spark runs, Athena scans | $12 |
| Platform 4 | Step Functions, Lambda, alarms, injected failures | $3 |
| Platform 5 | Glue on a ~20M-row copy, before and after tuning | $12 |
| Project 3 | Nova tokens, Titan embeddings, managed OpenSearch if allowed | $8 |
| Project 4 | Feature Store online + offline, Glue feature jobs | $6 |
| Projects 5–6 | Lambda, DynamoDB, Nova tokens, Athena, evaluation runs | $6 |
| **Total** | | **about $70 (working budget $120)** |

Stop rules: RDS PostgreSQL and RDS MySQL stopped between sessions; DMS stopped or deleted when CDC is not being worked on; online feature store deleted when Project 4 ends; never a Bedrock third-party model (Marketplace).

## 10. Risks and fallbacks

| Risk | Fallback |
|---|---|
| DMS can't sign in to the Postgres source | Done: moved from Express Aurora (IAM-only) to RDS PostgreSQL with password sign-in (`dms_user`); fallback Debezium |
| Managed OpenSearch not allowed on the Free plan | OpenSearch in Docker, same API |
| Glue costs more than estimated | Smaller workers, Flex, fewer reruns |
| Airflow in Docker only runs while the laptop is on | Trigger the daily run by hand; schedule documented as if on MWAA |
