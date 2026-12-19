# Text-to-SQL: the agent's safe area (Day 13)

Status: the safe area (YAML, masked tables, workgroup, role), the guard, the Athena runner, the log and
the agent (`agent/`) are built; the pilot and an answer key of ~90 questions (`eval/`) exist. Scoring the
agent against the key is the next step. Files: `semantic/*.yaml`, `scripts/draft_semantic.py`,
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
| `agg_daily_funnel_by_segment` | The same funnel split by device x product category x region (not by customer segment): summing it over categories or regions double counts sessions (a session can have events in several of them). One funnel table, `_by_device`, with a rule against summing devices, is safer. |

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

Review items (Day 13, Task 6, evidence in the Day 13 agent report): resolved and `review: true` removed for the channel codes (`W` web, `M` mobile: `generator/schemas.py:30`, `generator/simulate.py:303`, the fact_orders counts 6014 M / 5031 W), `brand_code` (`dbt/models/dim_product.sql:11`, `B01`-`B59`), `is_business_day` (`dbt/models/dim_date.sql:3,24`: Monday to Friday, no holidays) and the two aggregates (wording checked against their dbt SQL and against the numbers). The rule on `total_amount` is fixed: it is the gross amount before discount and **without** tax and shipping (paid = total_amount - discount_amount + tax_amount + shipping_amount, difference 0.00 on every non-failed payment). Still `review: true`: the payment method codes `CC/DC/PP/GC/AP` (no legend anywhere; the description says so).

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

## 8. The agent (Day 13, Task 6) and the answer key (Task 7)

`python -m agent.ask "question" [--json]` (beta, role `edp-beta-text2sql-agent`, workgroup
`edp-beta-agent`; plain Python and boto3 Converse, no framework):

1. `agent/retrieve.py`: word overlap of the question with each table's synonyms, names, column names
   and descriptions (deterministic); the top 3 tables, the tables they join to, and the 2 best sample SQLs.
2. `agent/prompt.py` + `prompts/text2sql_v1.txt`: only the chosen YAML goes to **Nova Pro** (temperature 0),
   which answers `{"out_of_scope", "reason", "sql"}`. Out of scope: the fixed reply "I can't answer that
   from the available data.", no SQL.
3. `agent/guard.py` then `agent/athena.py` (30 s). A guard refusal, an Athena error or a timeout gets ONE
   retry with the error text fed back; a second failure ends with a clean failure reply.
4. **Nova Lite** writes one sentence from at most the first 20 rows (no rows at all: a fixed reply).
5. Every attempt is one line in `agent_logs/` (`agent/log.py`): the Task 5 fields plus attempt,
   answer model, tokens, `out_of_scope` and `source` (`ask` or `eval`; all are columns of
   `text2sql_log`). Result rows are never logged.

`eval/text2sql_eval.yaml`: the answer key (question, `gold_sql`, category, difficulty; a few out-of-scope
questions with no SQL), written independently of the YAML samples and the pilot questions (checked by
`tests/test_eval.py`). `eval/gold_check.py` runs every gold SQL under the role and writes
`eval/REVIEW.md` (flagged pairs plus 20 random ones for a human). `eval/pilot.py` is the 6-question pilot.

## 9. Scoring the agent (Task 8)

`.venv/bin/python eval/score.py` (beta, AWS and Nova Pro) asks all pairs of the answer key in eval
mode: the same retrieval, prompt, guard, retry and log as `agent.ask`, no Nova Lite sentence, and both
the gold and the model's SQL pinned to the run's Iceberg snapshots (`eval/snapshots.py`).
`eval/compare.py` decides whether two results are equal: row order is ignored unless the gold SQL has
ORDER BY + LIMIT, columns are matched by their values, non-integer numbers are equal within 0.1 % of the gold
value (integers exactly), extra columns are allowed (tag `superset`).
An out-of-scope question is correct only if the agent refuses. Full records (with rows) go to
`s3://edp-beta-gold-<account>/eval_runs/<run_id>/`; the repository only gets
`eval/scores/<run_id>.md`. `--gold-only` runs the pinned gold SQL without Nova. `--rescore <run_id>`
judges a saved run again after the answer key changes: only the gold SQL runs (pinned to the run's
snapshots, which must not have been expired), the Nova results come from S3, and a new
`eval/scores/<run_id>-rescore-<UTC time>.md` is written. The answer key was reviewed on 19 Dec
(rules R1-R7). `--holdout` uses `eval/holdout.yaml` (12 pairs, only for checking: its failures never
choose a fix). `--ids`, `--cap` and `--snapshots-of <run_id>` score a subset against a saved run's
snapshots.

## Accuracy

Execution accuracy on beta, Nova Pro at temperature 0, one run per question. Full tables:
`eval/scores/20261219T191736Z-bd7fd8d.md`.

| | first (baseline_v1) | final |
|---|---|---|
| Answer key (95 pairs) | 71/95 (74.7%) | 82/95 (86.3%) |
| Hold-out (12 pairs) | 6/12 (50.0%) | 10/12 (83.3%) |

Both columns use the same compare rule (with the old 2-decimal rounding the first figures were 72/95
and 7/12: rounding had let two wrong ratios pass). The final 82/95 combines one full run with a
re-score of the 10 payments pairs, and the hold-out is small: one pair is 8 points.

What changed:

- Answer key: units sold and line value count only orders that count; reworded or replaced pairs with
  no single or no real answer; four pilot questions added.
- Semantic YAML: rules for units sold, discounts, counting people by `customer_id`, EXISTS instead of
  join, weeks and months, unpaid refunds; `fact_order_items` joins `fact_returns`.
- Prompt `text2sql_v2`: `_ts` columns are UTC, divide as double, one row per group, one row for
  "how many".
- Guard: the query's own CTE is no longer rewritten to an agent table of the same name.

A second round of fixes scored lower (79/95) and was reverted. Known gap: for New York clock times the
right filter is `order_ts >= TIMESTAMP '2026-10-02 20:00:00 America/New_York'`; `order_ts` is a
timestamp with time zone, and casting the converted value to `timestamp` gives UTC again.

## CI accuracy gate

Job `eval-gate` in `.github/workflows/ci.yml`. It scores the whole answer key (never the hold-out)
when a pull request changes `semantic/`, `prompts/`, `agent/` or `eval/` and comes from this
repository; any other PR passes in seconds. It assumes `edp-beta-ci-eval` (pull_request runs only),
which may assume the agent role and use the Gold bucket's `eval_runs/`. A run costs about $0.60 of
Nova Pro and takes about 10 minutes.

`eval/gate.py <run_id>` fails when the run has fewer than baseline - 4 correct pairs, when a category
loses 3 or more, when a pair was not scored, or when the baseline has another compare rule version
(`eval/compare.py` `VERSION`). The job summary shows the table against the baseline, the regressed
and improved ids, the Nova calls and the cost.

Nova Pro is not repeatable even at temperature 0: two runs with identical prompts scored 85 and 82 of
95 (38 SQL texts and 5 verdicts differed), hence the margins. A change that costs up to 4 pairs,
spread over categories, can pass: read the regressed ids in the summary.

Update the baseline (it never updates itself) after a run that should become the new floor, from the
laptop, then commit the file:

```bash
.venv/bin/python eval/gate.py --write-baseline <run_id>
```

The run's snapshots must still exist (the agent tables' old snapshots can be expired).

