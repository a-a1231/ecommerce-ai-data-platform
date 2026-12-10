# Data quality rules (agreed 10 Dec 2026)

Levels: 🔴 critical = stop before the next layer, set the batch aside, alert (Gold keeps yesterday's numbers). 🟡 warning = publish and alert.
Checks run on each new batch, before it is written where possible: Glue Data Quality at Bronze, Deequ in the Silver job before the MERGE, one table-level check after the MERGE. dbt tests stay at Gold.
Baseline (beta, profiled 10 Dec): clean (0 invalid rows, 0 duplicate keys); full days 1–4 Oct: orders 1,921–2,047, order_items 4,611–4,859, payments 1,994–2,105, order_status 1,921–2,046.

| # | Rule | Tables | Level | Where |
|---|---|---|---|---|
| 1 | Key not null and unique | orders.order_id, order_items.order_item_id, payments.payment_id, order_status.order_id | 🔴 | Silver (before + after MERGE) |
| 2 | Required columns not null | orders: order_ts, total_amount; order_items: order_id, product_id, quantity, unit_price; payments: order_id, amount, payment_status, payment_ts; order_status: status | 🔴 | Silver |
| 3 | Money and quantity >= 0 | the `non_negative` columns in config/silver/*.json | 🔴 | Silver |
| 4 | Share of invalid rows (_is_valid = false) | all 4 | 🟡 > 1%, 🔴 > 5% | Silver |
| 5 | Allowed values | payments.payment_status (captured, failed, partially_refunded, refunded); order_status.status (placed, shipped, delivered, cancelled, refunded); currency = USD | 🔴 | Silver |
| 6 | Bronze columns match what Silver expects | all 4 | 🔴 | Bronze |
| 7 | Bronze batch not empty | all 4 | 🔴 | Bronze |
| 8 | orders.status not null (an unknown status code becomes NULL in Silver) | orders | 🔴 | Silver |
| 9 | customer_id not null and trim(customer_id) <> '' | orders | 🟡 | Silver |
| 10 | Every item, payment and status has an order; every order has a status | order_items, payments, order_status, orders | 🟡 (the other side can arrive a run later) | Silver (after MERGE) |
| 11 | Rows per business day in the normal band | orders 🟡 outside 1,500–2,500, 🔴 < 1,000; order_items 🟡 outside 3,500–6,000, 🔴 < 2,300; payments 🟡 outside 1,500–2,600, 🔴 < 1,000; order_status as orders | 🟡/🔴 | Silver; replaced by an anomaly check vs recent runs as history grows |
| 12 | Freshness: new Bronze data within 26 h | all 4 | 🟡 (as critical it would block every run after a pause) | Bronze |

Not checkable through the live sources (Claude Code's code reading, 10 Dec): a duplicate ID is upserted away by the source writer, and a renamed column is refused by the generator. Day 6 · task 8 injects these through landing files instead.
