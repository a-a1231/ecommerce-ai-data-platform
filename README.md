# ecommerce-ai-data-platform

An end-to-end AI data platform I designed and built on AWS (free tier), with CI/CD, IaC, data quality, a lakehouse, streaming, feature stores and a text-to-SQL agent with an evaluation gate.

In more detail: changes from the order, payment and catalog databases and from DynamoDB land in an Apache Iceberg medallion lakehouse (Bronze, Silver, Gold), are checked at every layer, and are served to analytics, ML features, a real-time funnel and LLM applications (a RAG metadata search and a Text-to-SQL agent). It has 11 pieces (below), runs on one AWS Free plan account with synthetic data, and was built by one engineer with AI assistance.

## Architecture

The end-to-end diagram and a walk-through are in [docs/system_design.md](docs/system_design.md). The one-page design is [docs/design.md](docs/design.md), measured costs are in [docs/cost.md](docs/cost.md), and the decisions are in [docs/decisions/](docs/decisions/).

## Lineage

Sources to Gold, generated from the source and Silver configs and the dbt models by `scripts/lineage.py` (a test fails when it is out of date). The data quality history models are left out.

<!-- lineage:start -->
```mermaid
flowchart LR
  subgraph Sources
    src_accounts["accounts: DMS"]
    src_carts["carts: DynamoDB"]
    src_catalog["catalog: DMS"]
    src_funnel["funnel events: Kafka + Flink"]
    src_order_status["order_status: DynamoDB"]
    src_orders["orders: DMS"]
    src_payments["payments: DMS"]
    src_returns["returns: DMS"]
    src_sessions["sessions: DynamoDB"]
    src_shipments["shipments: files"]
    src_wishlists["wishlists: DynamoDB"]
  end
  subgraph Bronze
    bronze_carts["carts"]
    bronze_customers["customers"]
    bronze_funnel_events["funnel_events"]
    bronze_order_items["order_items"]
    bronze_order_status["order_status"]
    bronze_orders["orders"]
    bronze_payments["payments"]
    bronze_products["products"]
    bronze_returns_refunds["returns_refunds"]
    bronze_sessions["sessions"]
    bronze_shipments["shipments"]
    bronze_wishlists["wishlists"]
  end
  subgraph Silver
    silver_customers["customers"]
    silver_order_items["order_items"]
    silver_order_status["order_status"]
    silver_orders["orders"]
    silver_payments["payments"]
    silver_products["products"]
    silver_returns_refunds["returns_refunds"]
  end
  subgraph Gold
    agg_daily_funnel_by_device["agg_daily_funnel_by_device"]
    agg_daily_funnel_by_segment["agg_daily_funnel_by_segment"]
    agg_daily_sales_by_category["agg_daily_sales_by_category"]
    agg_weekly_returns_by_product["agg_weekly_returns_by_product"]
    completed_orders["completed_orders"]
    daily_revenue["daily_revenue"]
    dim_customer["dim_customer"]
    dim_date["dim_date"]
    dim_product["dim_product"]
    fact_order_items["fact_order_items"]
    fact_orders["fact_orders"]
    fact_payments["fact_payments"]
    fact_returns["fact_returns"]
    order_revenue["order_revenue"]
    snap_customers["snap_customers"]
  end
  bronze_customers --> silver_customers
  bronze_funnel_events --> agg_daily_funnel_by_device
  bronze_funnel_events --> agg_daily_funnel_by_segment
  bronze_order_items --> silver_order_items
  bronze_order_status --> silver_order_status
  bronze_orders --> silver_orders
  bronze_payments --> silver_payments
  bronze_products --> silver_products
  bronze_returns_refunds --> silver_returns_refunds
  dim_customer --> fact_order_items
  dim_customer --> fact_orders
  dim_customer --> fact_returns
  dim_date --> agg_weekly_returns_by_product
  dim_product --> agg_daily_sales_by_category
  dim_product --> agg_weekly_returns_by_product
  dim_product --> fact_order_items
  dim_product --> fact_returns
  fact_order_items --> agg_daily_sales_by_category
  fact_order_items --> agg_weekly_returns_by_product
  fact_returns --> agg_weekly_returns_by_product
  order_revenue --> daily_revenue
  order_revenue --> fact_orders
  silver_customers --> snap_customers
  silver_order_items --> fact_order_items
  silver_order_status --> completed_orders
  silver_order_status --> fact_orders
  silver_order_status --> order_revenue
  silver_orders --> completed_orders
  silver_orders --> fact_order_items
  silver_orders --> fact_orders
  silver_orders --> order_revenue
  silver_payments --> completed_orders
  silver_payments --> fact_payments
  silver_payments --> order_revenue
  silver_products --> dim_product
  silver_returns_refunds --> fact_returns
  snap_customers --> dim_customer
  src_accounts --> bronze_customers
  src_carts --> bronze_carts
  src_catalog --> bronze_products
  src_funnel --> bronze_funnel_events
  src_order_status --> bronze_order_status
  src_orders --> bronze_order_items
  src_orders --> bronze_orders
  src_payments --> bronze_payments
  src_returns --> bronze_returns_refunds
  src_sessions --> bronze_sessions
  src_shipments --> bronze_shipments
  src_wishlists --> bronze_wishlists
```
<!-- lineage:end -->

## The 11 pieces

| # | Piece | What it does | Where |
|---|---|---|---|
| 1 | Config-driven ELT | One Glue job loads every source into Bronze Iceberg; a new source is one config file | [config/sources/](config/sources/), [glue/bronze_load.py](glue/bronze_load.py) |
| 2 | CI/CD and infrastructure as code | AWS CDK for beta, gamma and prod; GitHub Actions deploys with OIDC, no stored keys | [infra/](infra/), [.github/workflows/](.github/workflows/) |
| 3 | Silver layer | Deduplicates, cleans and MERGEs Bronze changes with Spark | [glue/silver_load.py](glue/silver_load.py), [config/silver/](config/silver/) |
| 4 | Data quality | Glue Data Quality, Deequ and dbt tests stop bad data moving forward | [docs/dq-rules.md](docs/dq-rules.md) |
| 5 | Lakehouse standards and Gold | dbt on Athena builds Gold into an idle colour, then switches the views | [dbt/](dbt/), [docs/standards.md](docs/standards.md) |
| 6 | Automated recovery | Classifies failures, retries the transient ones, alerts on the rest | [docs/failure-types.md](docs/failure-types.md), [docs/runbook.md](docs/runbook.md) |
| 7 | Cost and performance | Measured baselines, then tuning of the biggest items | [docs/numbers/p5-summary.md](docs/numbers/p5-summary.md), [docs/cost.md](docs/cost.md) |
| 8 | LLM metadata enrichment and RAG search | Amazon Nova drafts table and column text, a person reviews it, Titan embeddings make it searchable | [glue/metadata_enrich.py](glue/metadata_enrich.py), [docs/numbers/p3-search-eval.md](docs/numbers/p3-search-eval.md) |
| 9 | Feature store | Daily point-in-time ML features; the online store was torn down to save cost, the offline tables remain | [docs/features.md](docs/features.md) |
| 10 | Real-time funnel | Kafka and Flink, run locally in Docker: view, cart, checkout and order per minute | [docs/funnel.md](docs/funnel.md), [sql/flink/](sql/flink/) |
| 11 | Text-to-SQL and evaluation | Semantic layer, masked views, a guarded agent and an answer key scored in CI | [docs/text_to_sql.md](docs/text_to_sql.md), [eval/](eval/) |

## How AI was used

- Claude Code wrote the code from prompts.
- Akshay made every design decision, through decision cards (a question, the options, the choice).
- Guardrails: [hooks](.claude/hooks/) block pushes to `main`, gamma and prod deploys and other never-do commands; code is deployed only by pull request and pipeline; CI checks every pull request, including an accuracy gate for the Text-to-SQL agent; a read-only [review agent](.claude/agents/) reviews changes.

## What would change at production scale

This build is small on purpose (free tier, synthetic data, one engineer). What would change at 100 times the volume or with a team (EMR or Redshift next to the lake, one account per stage, on-call paging, incremental Gold) is in [docs/system_design.md](docs/system_design.md); each design page and decision record ends with an "At production scale" block.

## Run the tests

Python 3.11 (Java 17 for the Spark tests). The tests are offline (no AWS).

```bash
python3.11 -m venv .venv
.venv/bin/pip install -e ".[dev,app,ml,infra]" pyspark==3.5.4 pandas==2.2.3   # infra: the CDK tests
.venv/bin/pip install --no-deps vendor/python/*.whl                           # PyDeequ
.venv/bin/pytest -q
.venv/bin/ruff check .
```

## How we work

- **Branches:** GitHub flow. One short-lived branch per task, cut from `main`, and a pull request back into `main`. `main` is protected (no direct pushes, required checks), and branches are deleted after merge.
- **Stages:** a merge to `main` that changes deployable files deploys beta, then gamma, through the pipeline; prod deploys only from a manual run of it. Stages share one account and are separated by names and tags.
- **Pull requests:** every PR fills in the template: what, why, how tested, data impact, cost and rollback.
