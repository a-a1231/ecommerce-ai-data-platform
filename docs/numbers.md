# Numbers

Measured results from real runs, one section per task. Beta only.

## 1.8 · Oct 1 load into the 8 sources

Day 0 (2026-10-01), seed 42, `small` scale, written with `python -m generator --write --day 0`.
The 8 sources are 9 tables, because `order_items` is its own table in the `orders` database.

### Rows after the load

Each count is the day's inserts minus its deletes, and it matches the dry run exactly.

| Source | Table | Rows |
|---|---|---|
| RDS PostgreSQL | `orders.orders` | 2,069 |
| RDS PostgreSQL | `orders.order_items` | 4,919 |
| RDS PostgreSQL | `payments.payments` | 2,141 |
| RDS PostgreSQL | `catalog.products` | 2,000 |
| RDS MySQL | `accounts.customers` | 8,000 |
| RDS MySQL | `returns.returns_refunds` | 0 |
| DynamoDB | `edp-beta-carts` | 1,242 |
| DynamoDB | `edp-beta-order-status` | 2,069 |
| DynamoDB | `edp-beta-sessions` | 22,430 |

`funnel_events` (33,502 events on day 0) is not written: Kafka comes later.

### Source settings (`setup_sources`)

| Check | Result |
|---|---|
| RDS PostgreSQL `rds.logical_replication` | on |
| MySQL `binlog_format` | ROW |
| MySQL `binlog_row_image` | FULL |
| MySQL binlog retention | 24 hours (set by `setup_sources`) |
| DynamoDB streams (carts, order-status, sessions) | enabled, `NEW_AND_OLD_IMAGES` |
| DynamoDB point-in-time recovery (all 3 tables) | enabled; turned off in the 20 Dec teardown |

### Load time

212 s to write day 0 (59,948 inserts, updates and deletes across the 9 tables).
