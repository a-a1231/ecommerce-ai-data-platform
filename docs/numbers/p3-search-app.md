# Table search app: four questions through the chain (Day 10, Task 6)

Run on the laptop, headless, against the beta search domain `edp-beta-search` (OpenSearch 2.19,
index `table_profiles`, the 21 table profiles from `_metadata/embeddings/profiles.jsonl`). Each
question goes through `app/rag.py`: `ProfileRetriever` (wraps `scripts/search_index.py`
`search_hits`, the same Titan V2 embedding, top 5, no filters) -> prompt -> Amazon Nova Lite
(`amazon.nova-lite-v1:0`, temperature 0) -> answer. The score is the search score,
`(1 + cosine) / 2` on the Lucene engine, so the gaps matter more than the values.

The prompt rules: answer ONLY from the 5 retrieved profiles; name every table recommended; Gold for
reporting, Silver for raw records; if none fits, answer exactly `No good match`; never invent a
table. After the answer, every table name in it is checked against the 5 retrieved; `invented`
below lists any that were not (none were).

## 1. "which table has refund amounts"

| Rank | Table | Score |
|---|---|---|
| 1 | `edp_beta_gold.fact_returns` | 0.7482 |
| 2 | `edp_beta_silver.returns_refunds` | 0.7446 |
| 3 | `edp_beta_gold.fact_payments` | 0.6698 |
| 4 | `edp_beta_gold.order_revenue` | 0.6463 |
| 5 | `edp_beta_silver.payments` | 0.6375 |

**Nova Lite's answer:** edp_beta_gold.fact_returns contains refund amounts as it includes a column named refund_amount which specifies the amount refunded in USD.

Tables named that were not retrieved: none.

## 2. "where can I find why an order was cancelled"

| Rank | Table | Score |
|---|---|---|
| 1 | `edp_beta_silver.order_status` | 0.6658 |
| 2 | `edp_beta_silver.returns_refunds` | 0.6314 |
| 3 | `edp_beta_gold.fact_returns` | 0.6230 |
| 4 | `edp_beta_gold.fact_orders` | 0.6190 |
| 5 | `edp_beta_gold.completed_orders` | 0.6109 |

**Nova Lite's answer:** edp_beta_silver.order_status contains the cancellation reason for orders, which is why an order was cancelled.

Tables named that were not retrieved: none.

## 3. "daily revenue for finance reporting"

| Rank | Table | Score |
|---|---|---|
| 1 | `edp_beta_gold.daily_revenue` | 0.7964 |
| 2 | `edp_beta_gold.order_revenue` | 0.7437 |
| 3 | `edp_beta_gold.agg_daily_sales_by_category` | 0.6719 |
| 4 | `edp_beta_gold.dq_daily` | 0.6200 |
| 5 | `edp_beta_gold.agg_weekly_returns_by_product` | 0.6032 |

**Nova Lite's answer:** edp_beta_gold.daily_revenue fits because it contains daily revenue data, which is suitable for finance reporting.

Tables named that were not retrieved: none.

## 4. "weather forecast by city"

| Rank | Table | Score |
|---|---|---|
| 1 | `edp_beta_gold.agg_daily_sales_by_category` | 0.5396 |
| 2 | `edp_beta_gold.dim_date` | 0.5389 |
| 3 | `edp_beta_gold.dq_daily` | 0.5365 |
| 4 | `edp_beta_gold.dq_history` | 0.5350 |
| 5 | `edp_beta_gold.daily_revenue` | 0.5350 |

**Nova Lite's answer:** No good match

Tables named that were not retrieved: none.

## What this shows

- **Right table first** for the refund, cancellation and daily revenue questions. For refunds, the
  Silver `returns_refunds` is a close second (0.7446 against 0.7482), and the answer picks the Gold
  `fact_returns`, as the Gold-for-reporting rule asks.
- **The cancellation answer rests on reviewed text.** `order_status.ost_rsn_cd` reads
  "Cancellation reason; empty unless the order was cancelled" in the profile. That is a cryptic
  source column the human review corrected (Day 10, Task 3): the first draft was "Code indicating
  the reason for the order status", which would not have pointed anyone to cancellations.
- **Off-topic is refused.** The weather question scores 0.5396 at best, and the top five are
  unrelated tables with nearly equal scores. Nova Lite answered `No good match`, as the rules ask.
  The scores alone would not have shown this: the retrieval always returns five tables. The model
  following the rule is what says no.
- **Four questions are a smoke test, not an accuracy measure.** There is no labelled set for
  search yet; the next step would be a list of questions with the table a person would pick.
