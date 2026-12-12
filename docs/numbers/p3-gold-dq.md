# Gold data quality (beta, edp_beta_gold)

Run with the `data-quality-check` skill: read-only Athena SELECTs, one UNION ALL query per table (no PII is
read: `dim_customer` holds none). Run on 12 Dec 2026. Rules: FAIL = 0 rows, null key, duplicate key,
negative amount, freshness over 72 h; WARN = freshness over 24 h, orphans.

## Summary

| Table | Rows | Key | Nulls | Duplicates | Negative amounts | Orphans | Freshness | Overall |
|---|---|---|---|---|---|---|---|---|
| fact_orders | 11,049 | order_id | 0 | 0 | 0 (5 columns) | order_date, customer_key: 0 | 1587 h old: FAIL | FAIL (freshness only) |
| fact_order_items | 26,225 | order_item_id | 0 | 0 | 0 (3 columns) | order_id, product_key, customer_key: 0 | 1611 h old: FAIL | FAIL (freshness only) |
| dim_customer | 8,130 | customer_key | 0 | 0 | n/a | n/a | 1635 h old: FAIL | FAIL (freshness only) |
| dim_product | 1,995 | product_key | 0 | 0 | 0 (price_amount) | n/a | 1637 h old: FAIL | FAIL (freshness only) |

### fact_orders

| Check | Result | Status | What it means |
|---|---|---|---|
| row_count | 11049 | PASS | Table has rows |
| null_order_id | 0 | PASS | Key is never null |
| duplicate_order_id | 0 | PASS | Key is unique |
| hours_since_order_ts | 1587 | FAIL | Hours since the latest data point (current time minus it) |
| max_order_ts | 2026-10-06 23:59:59.000000 UTC | INFO | Latest data point |
| negative_discount_amount | 0 | PASS | No negative amounts |
| negative_net_revenue_amount | 0 | PASS | No negative amounts |
| negative_shipping_amount | 0 | PASS | No negative amounts |
| negative_tax_amount | 0 | PASS | No negative amounts |
| negative_total_amount | 0 | PASS | No negative amounts |
| orphans_customer_key->dim_customer | 0 | PASS | Every child key has a parent row (the unknown member counts as a parent) |
| orphans_order_date->dim_date | 0 | PASS | Every child key has a parent row (the unknown member counts as a parent) |
| unknown_member_customer_key (info) | 67 | INFO | Rows pointing at the unknown member (expected: blank or deleted source keys) |

Query:

```sql
select '1 row_count' check_name, cast(count(*) as varchar) result from edp_beta_gold.fact_orders union all select '2 null_order_id', cast(count(*) as varchar) from edp_beta_gold.fact_orders where order_id is null union all select '3 duplicate_order_id', cast(count(*) as varchar) from (select order_id from edp_beta_gold.fact_orders group by order_id having count(*)>1) union all select '4 max_order_ts', cast(max(order_ts) as varchar) from edp_beta_gold.fact_orders union all select '4 hours_since_order_ts', cast(date_diff('hour', cast(max(order_ts) as timestamp), current_timestamp) as varchar) from edp_beta_gold.fact_orders union all select '5 negative_total_amount', cast(count(*) as varchar) from edp_beta_gold.fact_orders where total_amount < 0 union all select '5 negative_discount_amount', cast(count(*) as varchar) from edp_beta_gold.fact_orders where discount_amount < 0 union all select '5 negative_tax_amount', cast(count(*) as varchar) from edp_beta_gold.fact_orders where tax_amount < 0 union all select '5 negative_shipping_amount', cast(count(*) as varchar) from edp_beta_gold.fact_orders where shipping_amount < 0 union all select '5 negative_net_revenue_amount', cast(count(*) as varchar) from edp_beta_gold.fact_orders where net_revenue_amount < 0 union all select '6 orphans_customer_key->dim_customer', cast(count(*) as varchar) from edp_beta_gold.fact_orders a left join edp_beta_gold.dim_customer b on a.customer_key=b.customer_key where a.customer_key is not null and b.customer_key is null union all select '6 orphans_order_date->dim_date', cast(count(*) as varchar) from edp_beta_gold.fact_orders a left join edp_beta_gold.dim_date b on a.order_date=b.calendar_date where a.order_date is not null and b.calendar_date is null union all select '7 unknown_member_customer_key (info)', cast(count(*) as varchar) from edp_beta_gold.fact_orders where customer_key='unknown' order by 1
```

### fact_order_items

| Check | Result | Status | What it means |
|---|---|---|---|
| row_count | 26225 | PASS | Table has rows |
| null_order_item_id | 0 | PASS | Key is never null |
| duplicate_order_item_id | 0 | PASS | Key is unique |
| hours_since_order_date | 1611 | FAIL | Hours since the latest data point (current time minus it) |
| max_order_date | 2026-10-06 | INFO | Latest data point |
| negative_line_amount | 0 | PASS | No negative amounts |
| negative_line_discount_amount | 0 | PASS | No negative amounts |
| negative_unit_price_amount | 0 | PASS | No negative amounts |
| orphans_customer_key->dim_customer | 0 | PASS | Every child key has a parent row (the unknown member counts as a parent) |
| orphans_order_id->fact_orders | 0 | PASS | Every child key has a parent row (the unknown member counts as a parent) |
| orphans_product_key->dim_product | 0 | PASS | Every child key has a parent row (the unknown member counts as a parent) |
| unknown_member_customer_key (info) | 162 | INFO | Rows pointing at the unknown member (expected: blank or deleted source keys) |
| unknown_member_product_key (info) | 99 | INFO | Rows pointing at the unknown member (expected: blank or deleted source keys) |

Query:

```sql
select '1 row_count' check_name, cast(count(*) as varchar) result from edp_beta_gold.fact_order_items union all select '2 null_order_item_id', cast(count(*) as varchar) from edp_beta_gold.fact_order_items where order_item_id is null union all select '3 duplicate_order_item_id', cast(count(*) as varchar) from (select order_item_id from edp_beta_gold.fact_order_items group by order_item_id having count(*)>1) union all select '4 max_order_date', cast(max(order_date) as varchar) from edp_beta_gold.fact_order_items union all select '4 hours_since_order_date', cast(date_diff('hour', cast(max(order_date) as timestamp), current_timestamp) as varchar) from edp_beta_gold.fact_order_items union all select '5 negative_unit_price_amount', cast(count(*) as varchar) from edp_beta_gold.fact_order_items where unit_price_amount < 0 union all select '5 negative_line_discount_amount', cast(count(*) as varchar) from edp_beta_gold.fact_order_items where line_discount_amount < 0 union all select '5 negative_line_amount', cast(count(*) as varchar) from edp_beta_gold.fact_order_items where line_amount < 0 union all select '6 orphans_order_id->fact_orders', cast(count(*) as varchar) from edp_beta_gold.fact_order_items a left join edp_beta_gold.fact_orders b on a.order_id=b.order_id where a.order_id is not null and b.order_id is null union all select '6 orphans_product_key->dim_product', cast(count(*) as varchar) from edp_beta_gold.fact_order_items a left join edp_beta_gold.dim_product b on a.product_key=b.product_key where a.product_key is not null and b.product_key is null union all select '6 orphans_customer_key->dim_customer', cast(count(*) as varchar) from edp_beta_gold.fact_order_items a left join edp_beta_gold.dim_customer b on a.customer_key=b.customer_key where a.customer_key is not null and b.customer_key is null union all select '7 unknown_member_customer_key (info)', cast(count(*) as varchar) from edp_beta_gold.fact_order_items where customer_key='unknown' union all select '7 unknown_member_product_key (info)', cast(count(*) as varchar) from edp_beta_gold.fact_order_items where product_key='unknown' order by 1
```

### dim_customer

| Check | Result | Status | What it means |
|---|---|---|---|
| row_count | 8130 | PASS | Table has rows |
| null_customer_key | 0 | PASS | Key is never null |
| duplicate_customer_key | 0 | PASS | Key is unique |
| hours_since_signup_ts | 1635 | FAIL | Hours since the latest data point (current time minus it) |
| max_signup_ts | 2026-10-04 23:42:56.000000 UTC | INFO | Latest data point |

Query:

```sql
select '1 row_count' check_name, cast(count(*) as varchar) result from edp_beta_gold.dim_customer union all select '2 null_customer_key', cast(count(*) as varchar) from edp_beta_gold.dim_customer where customer_key is null union all select '3 duplicate_customer_key', cast(count(*) as varchar) from (select customer_key from edp_beta_gold.dim_customer group by customer_key having count(*)>1) union all select '4 max_signup_ts', cast(max(signup_ts) as varchar) from edp_beta_gold.dim_customer union all select '4 hours_since_signup_ts', cast(date_diff('hour', cast(max(signup_ts) as timestamp), current_timestamp) as varchar) from edp_beta_gold.dim_customer order by 1
```

### dim_product

| Check | Result | Status | What it means |
|---|---|---|---|
| row_count | 1995 | PASS | Table has rows |
| null_product_key | 0 | PASS | Key is never null |
| duplicate_product_key | 0 | PASS | Key is unique |
| hours_since_updated_ts | 1637 | FAIL | Hours since the latest data point (current time minus it) |
| max_updated_ts | 2026-10-04 22:33:35.000000 UTC | INFO | Latest data point |
| negative_price_amount | 0 | PASS | No negative amounts |

Query:

```sql
select '1 row_count' check_name, cast(count(*) as varchar) result from edp_beta_gold.dim_product union all select '2 null_product_key', cast(count(*) as varchar) from edp_beta_gold.dim_product where product_key is null union all select '3 duplicate_product_key', cast(count(*) as varchar) from (select product_key from edp_beta_gold.dim_product group by product_key having count(*)>1) union all select '4 max_updated_ts', cast(max(updated_ts) as varchar) from edp_beta_gold.dim_product union all select '4 hours_since_updated_ts', cast(date_diff('hour', cast(max(updated_ts) as timestamp), current_timestamp) as varchar) from edp_beta_gold.dim_product union all select '5 negative_price_amount', cast(count(*) as varchar) from edp_beta_gold.dim_product where price_amount < 0 order by 1
```

## Overall: FAIL, from freshness only

Every other check passes: no nulls, no duplicate keys, no negative amounts and no orphans in any table.

The freshness FAIL is expected here, not a data defect: the data is synthetic and the last simulated day is
6 Oct 2026 (the latest customer and product changes are 4 Oct), while the check compares with the current
date (11 Dec 2026, 1,587 to 1,637 hours). It will fail until a new day is generated and loaded; it becomes
meaningful when the daily pipeline runs on current data.

Unknown-member rows (information, not a failure): `fact_orders` 67 orders with a blank or unknown customer;
`fact_order_items` 162 lines with an unknown customer and 99 with a deleted product.

## Follow-up queries (read-only)

```sql
-- Freshness: the latest days in fact_orders
select order_date, count(*) as orders from edp_beta_gold.fact_orders
group by order_date order by order_date desc limit 20;

-- Rows on the unknown member
select order_id, customer_id, order_date from edp_beta_gold.fact_orders
where customer_key = 'unknown' order by order_date desc limit 20;
```
