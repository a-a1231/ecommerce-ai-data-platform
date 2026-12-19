# Text-to-SQL: the agent's safe area (Day 13)

Status: D1-D5 built (YAML, tests, masked tables, workgroup and role). The agent itself (Task 5 and
later) is not built yet. Files: `semantic/*.yaml`, `scripts/draft_semantic.py`,
`scripts/build_agent_views.py`, `scripts/probe_agent_views.py`, `tests/test_semantic.py`.

## 1. Scope

A person asks a business question in plain English; an LLM (Amazon Nova Pro, Nova Lite for small
steps) writes one read-only Athena SELECT; the answer is the rows. The LLM sees only the semantic
YAML (names, types, descriptions, rules, samples) and runs queries only against **agent tables**:
masked copies of 12 Gold tables in `edp_<stage>_agent_views`. It never touches Bronze, Silver or
Gold. Business numbers use exactly the definitions of `docs/design.md` section 1 (revenue, completed
orders, AOV, Eastern business day); each YAML repeats the ones it needs under `definitions`.

Out of scope: writing data, free-form access to the lake, any non-Amazon model, any stage but beta.

## 2. The 12 agent tables and why

| Area | Table | Why it is in |
|---|---|---|
| Orders | `fact_orders` | One row per order: status, channel, amounts, the revenue flags (`counts_for_revenue`, `net_revenue_amount`). Most questions start here. |
| Orders | `completed_orders` | The business "completed order" (delivered, not cancelled, not test, not fully refunded) with paid and refunded totals. |
| Orders | `fact_order_items` | Order lines: units and line amounts, the join to products. |
| Returns | `fact_returns` | One row per returned line: type, reason, refund. |
| Returns | `agg_weekly_returns_by_product` | Ready-made weekly units sold and returned per product (cohort return rate). |
| Payments | `fact_payments` | One row per payment: method, status, failures, refunds. |
| Customers | `dim_customer` | Region, segment, status, acquisition channel (current row or history). No name, email, phone or address exists here. |
| Products | `dim_product` | Product name, category, brand, price, active flag. |
| Calendar | `dim_date` | Weeks, months, weekends, business days (Eastern). |
| Sales | `daily_revenue` | The governed revenue, orders and AOV per day. |
| Sales | `agg_daily_sales_by_category` | Units and line revenue per category per day. |
| Funnel | `agg_daily_funnel_by_device` | Distinct sessions per funnel step and conversions per day and device. |

## 3. Tables left out, and why

| Table | Why not |
|---|---|
| `order_revenue` | An intermediate model with plain `customer_id`. Its answers come from `fact_orders` (same flags and net revenue) and `daily_revenue`; one definition of revenue is easier to keep right. |
| `dq_daily`, `dq_history` | Platform data-quality bookkeeping, not business data; nobody asks the agent about it and it only widens the surface. |
| `agg_daily_funnel_by_segment` | The same funnel split by customer segment: summing it over segments double counts sessions (a session can have events in several segments). One funnel table, `_by_device`, with a rule against summing devices, is safer. |

## 4. Masking rules

PII class per column (`pii` in the YAML, taken from the `meta.pii` tags of `dbt/models/schema.yml`):

| `pii` | `masked` | What the agent table has |
|---|---|---|
| `direct` (name, email, phone, address) | `dropped` | Nothing: the column is left out. (None of the 12 tables has one: direct PII lives only in Silver `customers`; Gold `dim_customer` never had it.) |
| `id` (customer_id, customer_key) | `hashed` | `to_hex(sha256(to_utf8(<salt> \|\| CAST(col AS varchar))))` under the same column name: 64 hex characters, the same value for the same customer in every table, so joins and distinct counts still work. |
| `none` | `kept` | The column as it is. |

Hashed today: `customer_key` in `fact_orders`, `fact_order_items`, `fact_returns`, `dim_customer`;
`customer_id` in `fact_orders`, `fact_returns`, `dim_customer`, `completed_orders`.
The salt is the SSM SecureString `/edp/<stage>/agent/hash-salt` (random, created by the build script
if missing, never printed or committed; rotating it changes every hash at the next build). It is sent
to Athena as an execution parameter, not in the query text.

Build (`build_agent_views.py`, run by the `silver_gold` DAG after `dbt_build`, beta only): first run
`CREATE TABLE AS` (Iceberg, `s3://edp-<stage>-gold-<account>/agent_views/<table>/`), later runs
`DELETE` + `INSERT` (old snapshots stay for time travel). Between the DELETE and the INSERT a table
is empty for a moment; a failed build alerts and leaves Gold alone. The agent tables are copies of
the **current** Gold: they are as fresh as the last DAG run.

## 5. Access model

- One role, `edp-<stage>-text2sql-agent`; only the IAM user `akshay-admin` may assume it; sessions
  last at most 2 hours. No other principal, no stored keys.
- Athena: Start / Get / GetResults / Stop on the workgroup `edp-<stage>-agent` only. The workgroup
  enforces its settings: 100 MB scanned per query (a bigger query is cancelled), results in
  `s3://edp-<stage>-gold-<account>/agent_results/`, SSE-S3.
- Glue: read the catalog, the database `edp_<stage>_agent_views` and its tables. Nothing else, so
  Bronze, Silver and Gold (and their definitions) cannot even be described.
- S3: read `agent_views/`, read and write `agent_results/`, list those two prefixes.
- Bedrock: `InvokeModel` on Amazon Nova Pro and Nova Lite only (same model ARNs as the Day 10 jobs).
- Athena has no per-workgroup query **timeout**: the agent stops slow queries itself with
  `StopQueryExecution` (Task 5). The 100 MB cutoff is the hard stop on cost.
- Lake Formation is not used for this; if it ever gets in the way, that is reported, not worked
  around.

Checked by `tests/test_infra.py` (policy shape) and, after deploy, by `scripts/probe_agent_views.py`
(the role can count `daily_revenue`, is denied `edp_<stage>_gold.dim_customer`, every sample runs).

## 6. The semantic YAML

One file per table, `semantic/<table>.yaml`: `table`, `agent_table`, `description`, `grain`,
`columns` (name, type, description, `allowed_values` when few, `pii`, `masked`), `joins` (to, on,
relationship), `definitions`, `rules`, `synonyms`, `samples` (question + SQL on the agent tables,
bare table names). `review: true` (on the table or a column) marks text that still needs a person's
decision. `scripts/draft_semantic.py` creates missing files from dbt's `schema.yml` and the Glue
types and never overwrites an edited one. `tests/test_semantic.py` (CI, offline) checks the
structure, the columns against dbt's, and every sample with sqlglot (Trino): only the 12 tables, only
columns that exist after masking, no dropped column.

Open review items (marked `review: true`): channel codes `W`/`M`, payment method codes
`CC/DC/PP/GC/AP`, `brand_code`, `is_business_day`, and the two aggregate tables (their numbers differ
from the governed ones: `agg_daily_sales_by_category` is line revenue, not net revenue;
`agg_weekly_returns_by_product` is a sales-week cohort, not "returns within 30 days of delivery").

## 7. Seed questions (about 15, two per area)

| # | Area | Question | Tables |
|---|---|---|---|
| 1 | Sales | What were revenue, orders and average order value for the latest 7 days? | `daily_revenue` |
| 2 | Sales | Which categories sold the most units and line revenue? | `agg_daily_sales_by_category` |
| 3 | Orders | How many orders were cancelled in each sales channel? | `fact_orders` |
| 4 | Orders | How many orders were completed on each of the latest 7 delivery days? | `completed_orders` |
| 5 | Orders | How much revenue did first orders and repeat orders bring in? | `fact_orders` |
| 6 | Items | What are the 5 best-selling products by units? | `fact_order_items`, `dim_product` |
| 7 | Products | How many active products and what average list price does each category have? | `dim_product` |
| 8 | Returns | What are the most common return reasons? | `fact_returns` |
| 9 | Returns | Which products have the highest return rate (at least 10 units sold)? | `agg_weekly_returns_by_product` |
| 10 | Payments | What share of payments fail for each payment method? | `fact_payments` |
| 11 | Payments | How much money was paid with each payment method? | `fact_payments` |
| 12 | Customers | How many current customers are in each segment? | `dim_customer` |
| 13 | Customers | How many opted-in current customers came from each acquisition channel? | `dim_customer` |
| 14 | Funnel | What was the checkout-to-order conversion on mobile for the latest 7 days? | `agg_daily_funnel_by_device` |
| 15 | Calendar | How many business days does each month of 2026 have? | `dim_date` |

All 15 are samples in the YAML (a few tables carry a second one) and run in the probe.
