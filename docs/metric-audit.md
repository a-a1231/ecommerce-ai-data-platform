# Metric audit

Audit of the three dashboard queries that existed before the platform, compared with the signed-off definitions in `docs/design.md` section 1. Numbers are from Athena on `edp_beta_bronze` for order/payment/delivery day 2026-10-03. Decisions below were made by the data engineer on 9 Dec.

## 1. The legacy dashboards

| Dashboard | Team | Shows | File |
|---|---|---|---|
| Daily revenue | Finance | Money collected per day | `dashboards/finance_daily_revenue.sql` (reads Gold; the old Bronze query is in git history) |
| Completed orders | Operations | Orders completed per day | `dashboards/ops_completed_orders.sql` (reads Gold; the old Bronze query is in git history) |
| Campaign scorecard | Marketing | Revenue, orders and average order value per day | `dashboards/marketing_scorecard.sql` (reads Gold; the old Bronze query is in git history) |

Numbers for 2026-10-03:

| Dashboard | Revenue | Orders | AOV |
|---|---|---|---|
| Finance | 243,175.99 | | |
| Ops | | 1,921 completed | |
| Marketing | 464,092.12 | 3,846 | 120.67 |

Only **289** orders were actually delivered that day (`order_status`, latest status `delivered`, `delivered_at` on 2026-10-03). Ops reports 1,921 "completed" orders, more than six times as many.

## 2. Where the rules differ

| Rule | Finance | Ops | Marketing | Signed-off rule (design.md §1) |
|---|---|---|---|---|
| Source table | `payments` | `order_status` | `orders` | Money from orders, delivery from order status (see decision 4A) |
| One row per order | Latest version per `payment_id`, deletes dropped | Latest version per `order_id`, deletes dropped | Every CDC version, delete rows included | One current row per key |
| Discounts | Net (`amount` is already after discount) | Not applicable | Not subtracted (`total_amount` is gross) | Subtracted |
| Tax and shipping | Included (`amount` includes both) | Not applicable | Excluded | Excluded |
| Refunds | Not subtracted | Not subtracted | Not subtracted | Subtracted |
| Cancelled orders | Not filtered (only failed payments dropped) | Dropped only because the latest status is not shipped/delivered | Dropped (`ord_sts_cd <> 'X'`) | Excluded |
| Test orders | Included | Included | Included | Excluded |
| Meaning of "completed" | Not shown; a payment with status captured or refunded counts as revenue | Latest status is shipped or delivered | Not shown; any non-cancelled order counts | Delivered and not fully refunded |
| Day and time zone | `payment_ts`, America/New_York | `shipped_at`, UTC | `order_ts`, UTC | Order date for revenue and AOV, delivery date for completed orders |

## 3. Decisions (data engineer, 9 Dec)

- **1A. Day = business day in America/New_York.** Timestamps stay UTC in Silver and are converted only when counting days, so no data is changed and the rule lives in one place.
- **2A. A refund restates the original order day.** Revenue counts on the order date, restated for 30 days and final after 30, which matches the signed-off rule and the 30-day reprocessing window.
- **3A. Subtract only the product share of a refund:** `total refunded × (total_amount − discount_amount) / the order's total paid` (non-failed payments, summed per order, so split payments are not over-subtracted). Tax and shipping are outside revenue, so refunding them must not reduce it.
- **4A. Money and cancellation come from `orders` (Postgres); shipped and delivered times come from `order_status` (DynamoDB).** An order is cancelled if either source says so, because the two systems can disagree and a cancelled order must never count.

**Task 3 decisions (dbt models on Silver):**

- **6A. Gold models are rebuilt in full on every run** (Iceberg tables, no incremental logic), so a restated refund or a late status change is picked up without special cases.
- **7A. Average order value is a column of `daily_revenue`, not its own model**, so revenue and AOV can never be computed from different sets of orders.
- **8A. Revenue counts only orders with at least one captured payment** (a payment with status `captured`, `partially_refunded` or `refunded`). This clarifies Dana's rule: an order that was never paid is not revenue.

## 4. Final definitions

All definitions use the Silver tables: one current row per key, deletes removed, `is_test` as a real boolean (it is a string in Bronze). "Day" means the America/New_York calendar day of a UTC timestamp.

**Cancelled** (an order is cancelled if either holds): `orders.status = 'cancelled'` (the Bronze code `ord_sts_cd = 'X'`), or `order_status.status = 'cancelled'`.
**Eligible order:** not cancelled and `orders.is_test = false`.

### Revenue (per order day)

- Day: `orders.order_ts`, Eastern.
- Sum over eligible orders that have at least one captured payment (decision 8A) of `orders.total_amount − orders.discount_amount`,
- minus the product share of refunds: `sum(payments.refund_amount) × (orders.total_amount − orders.discount_amount) / the order's total paid`, where total paid is `sum(payments.amount)` over the order's payments that are not `failed`.
- Tax (`tax_amount`) and shipping (`shipping_amount`) are never included. Restated for 30 days (decision 2A).

### Completed orders (per delivery day)

- Day: `order_status.delivered_at`, Eastern (`order_status.status = 'delivered'`).
- Count of orders that are eligible and not fully refunded: total refunded on the order (`sum(payments.refund_amount)`) is below total captured (`sum(payments.amount)` for payments that are not `failed`).

### Average order value (per order day)

- Revenue (above) ÷ count of the orders that count for revenue, same Eastern order day (`orders.order_ts`). Decision 8A applies to the count as well, so revenue and AOV use the same orders.

### Models for Task 3 (dbt)

| Definition | dbt model | Main columns |
|---|---|---|
| Revenue per order | `order_revenue` (one row per order) | `orders.order_ts`, `orders.total_amount`, `orders.discount_amount`, `orders.status`, `orders.is_test`, `order_status.status`, `payments.amount`, `payments.payment_status`, `payments.refund_amount` |
| Completed orders | `completed_orders` (one row per completed order) | `order_status.delivered_at`, `order_status.status`, `orders.status`, `orders.is_test`, `payments.amount`, `payments.refund_amount` |
| Revenue, orders and average order value | `daily_revenue` (one row per order day; `aov` is a column, decision 7A) | `order_revenue.order_day`, `net_revenue`, `counts_for_revenue` |

Return rate, conversion and the feature-group metrics are outside this audit.
