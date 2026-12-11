# Gold questions

Gold is designed from the questions BI brings, not from the source tables. Each question below names who asks it,
how often, which Gold tables will answer it and the grain those tables need. Tables are named by `docs/standards.md` S2
(`fact_`, `dim_`, `agg_`). Everything marked planned does not exist yet; the three dashboard models
(`order_revenue`, `completed_orders`, `daily_revenue`) keep their names. Askers and frequencies are proposals to confirm with BI.

| # | Question | Typical asker | How often | Gold table(s) that will answer it | Grain needed |
|---|---|---|---|---|---|
| Q1 | Daily revenue, orders and average order value (AOV) | Management, finance | Daily | `daily_revenue`, `order_revenue` (exist) | One row per order; one row per business day |
| Q2 | Revenue and units by product category, per day | Merchandising | Daily | `fact_order_items` + `dim_product`; `agg_daily_sales_by_category` (planned) | One row per order line (`fact_order_items`); one row per product (`dim_product`); one row per category and day (the aggregate) |
| Q3 | Top 20 products by revenue, weekly | Merchandising, marketing | Weekly | `fact_order_items` + `dim_product` (planned) | One row per order line |
| Q4 | New vs returning customers: orders and AOV | Marketing, CRM | Weekly | `fact_orders` + `dim_customer` (planned) | One row per order; one row per customer |
| Q5 | Payment method mix and failed payment rate | Finance, payments | Daily | `fact_payments` (planned) | One row per payment |
| Q6 | Order lifecycle: % shipped, delivered and cancelled; days to deliver | Operations, support | Daily | `fact_orders` (planned) | One row per order, with the status times |
| Q7 | Return rate by product and category, weekly | Merchandising, operations | Weekly | `fact_returns` + `dim_product`; `agg_weekly_returns_by_product` (planned) | One row per returned item; one row per product and week for the aggregate |
| Q8 | Repeat purchase within 30 days | Marketing, CRM | Weekly | `fact_orders` + `dim_customer` (planned) | One row per order; one row per customer |

## Notes
- Facts stay one row per grain: `fact_orders` per order, `fact_order_items` per order line, `fact_payments` per payment, `fact_returns` per returned item.
- Definitions of revenue, AOV and the other metrics are the ones in `docs/design.md` section 1.
- Q4 and Q8 need `dim_customer`, which holds the PII (name, email, phone, address); Text-to-SQL sees masked views only.
