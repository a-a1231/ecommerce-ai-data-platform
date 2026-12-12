# Gold star schema on beta (12 Dec 2026)

First dbt build of the star schema on beta: `snap_customers` (SCD2 on Silver customers), dimensions
`dim_customer`, `dim_product`, `dim_date` and facts `fact_orders`, `fact_order_items`, `fact_payments`,
`fact_returns`. Decisions: no PII in `dim_customer`; an unknown member (`customer_key` / `product_key` =
`unknown`) in `dim_customer` and `dim_product`, so no fact key is null.

## Build

First `dbt build`: PASS 142, WARN 1, ERROR 1 (144 nodes). The one error was my own test: `day_of_week`
`accepted_values` compared a number with quoted strings (TYPE_MISMATCH); fixed with `quote: false`, and
`dbt test --select dim_date` then passed (19 of 19). The one warning is the existing Silver relationship
(4 orders without an `order_status` row). After the fix: 0 errors.

## Reconciliation

**orders: fact vs Silver (valid / all)**

| fact | silver_valid | silver_all |
|---|---|---|
| 11049 | 11049 | 11049 |

**order lines: fact vs Silver (valid lines with a valid order / all)**

| fact | silver_valid_with_order | silver_all |
|---|---|---|
| 26225 | 26225 | 26225 |

**payments: fact vs Silver (valid / all)**

| fact | silver_valid | silver_all |
|---|---|---|
| 11444 | 11444 | 11444 |

**returns: fact vs Silver (valid / all)**

| fact | silver_valid | silver_all |
|---|---|---|
| 14 | 14 | 14 |

**revenue: fact_orders vs daily_revenue**

| fact_orders_net_revenue | daily_revenue_sum | fact_orders_counted | daily_revenue_orders |
|---|---|---|---|
| 1227500.19 | 1227500.19 | 10598 | 10598 |

**line revenue: by category (with unknown) vs without the join**

| by_category_sum | no_join_sum | unknown_category_part | unknown_lines |
|---|---|---|---|
| 1278889.68 | 1278889.68 | 4180.03 | 99 |

**unknown members**

| orders_unknown_customer | lines_unknown_product | returns_unknown | dim_customer_rows | dim_product_rows |
|---|---|---|---|---|
| 67 | 99 | 1 | 8130 | 1995 |

All three checks hold: the fact row counts equal Silver; `sum(fact_orders.net_revenue_amount)` over orders that
count for revenue equals `sum(daily_revenue.revenue)` to the cent (10,598 orders both sides); revenue by category
(with the `unknown` category, 99 lines of products deleted from the catalog, 4,180.03) equals the sum without the join.

## Q1-Q8 from Gold

Questions are in `docs/gold-questions.md`. Each is one query on the Gold tables; results show the top rows. The
data covers 30 Sep to 6 Oct 2026 (6 days; 5 Oct is the half-volume day).

### Q1 daily revenue, orders, AOV

```sql
select order_day, revenue, orders, aov from edp_beta_gold.daily_revenue order by order_day desc limit 5
```

| order_day | revenue | orders | aov |
|---|---|---|---|
| 2026-10-06 | 233114.23 | 1968 | 118.45 |
| 2026-10-05 | 107664.97 | 970 | 110.99 |
| 2026-10-04 | 212901.23 | 1881 | 113.19 |
| 2026-10-03 | 212714.73 | 1836 | 115.86 |
| 2026-10-02 | 229667.96 | 1924 | 119.37 |

### Q2 revenue and units by category, per day (latest day)

```sql
select d.order_date, p.category, cast(sum(d.line_amount) as decimal(18,2)) revenue, sum(d.quantity) units
from edp_beta_gold.fact_order_items d join edp_beta_gold.dim_product p on p.product_key = d.product_key
where not d.is_test_order and d.order_date = (select max(order_date) from edp_beta_gold.fact_order_items)
group by d.order_date, p.category order by revenue desc limit 10
```

| order_date | category | revenue | units |
|---|---|---|---|
| 2026-10-06 | electronics | 72153.99 | 664 |
| 2026-10-06 | home | 37461.99 | 721 |
| 2026-10-06 | sports | 29766.58 | 708 |
| 2026-10-06 | books | 22295.79 | 1088 |
| 2026-10-06 | beauty | 21640.71 | 838 |
| 2026-10-06 | toys | 20456.37 | 933 |
| 2026-10-06 | apparel | 17791.25 | 743 |
| 2026-10-06 | grocery | 14169.92 | 651 |
| 2026-10-06 | unknown | 392.32 | 9 |

### Q3 top 20 products by revenue, latest week

```sql
select w.week_start_date, p.product_id, p.product_name, p.category, cast(sum(i.line_amount) as decimal(18,2)) revenue
from edp_beta_gold.fact_order_items i join edp_beta_gold.dim_product p on p.product_key = i.product_key join edp_beta_gold.dim_date w on w.calendar_date = i.order_date
where not i.is_test_order and p.product_key <> 'unknown'
  and w.week_start_date = (select max(w2.week_start_date) from edp_beta_gold.fact_order_items i2 join edp_beta_gold.dim_date w2 on w2.calendar_date = i2.order_date)
group by 1, 2, 3, 4 order by revenue desc limit 20
```

| week_start_date | product_id | product_name | category | revenue |
|---|---|---|---|---|
| 2026-10-05 | 10 | Electronics item 10 | electronics | 8760.57 |
| 2026-10-05 | 8 | Home item 8 | home | 8153.57 |
| 2026-10-05 | 18 | Electronics item 18 | electronics | 5550.37 |
| 2026-10-05 | 65 | Electronics item 65 | electronics | 4904.89 |
| 2026-10-05 | 69 | Electronics item 69 | electronics | 4600.57 |
| 2026-10-05 | 5 | Toys item 5 | toys | 4257.78 |
| 2026-10-05 | 4 | Beauty item 4 | beauty | 4041.49 |
| 2026-10-05 | 29 | Electronics item 29 | electronics | 3671.47 |
| 2026-10-05 | 1 | Books item 1 | books | 3511.40 |
| 2026-10-05 | 12 | Home item 12 | home | 3088.74 |
| 2026-10-05 | 291 | Home item 291 | home | 2597.94 |
| 2026-10-05 | 269 | Electronics item 269 | electronics | 2566.88 |
| 2026-10-05 | 3 | Books item 3 | books | 2397.02 |
| 2026-10-05 | 23 | Sports item 23 | sports | 2257.82 |
| 2026-10-05 | 169 | Electronics item 169 | electronics | 2122.23 |
| 2026-10-05 | 6 | Apparel item 6 | apparel | 1983.38 |
| 2026-10-05 | 142 | Electronics item 142 | electronics | 1827.07 |
| 2026-10-05 | 136 | Electronics item 136 | electronics | 1705.64 |
| 2026-10-05 | 108 | Sports item 108 | sports | 1629.89 |
| 2026-10-05 | 37 | Electronics item 37 | electronics | 1593.30 |

### Q4 new vs returning customers: orders and AOV

```sql
select case when is_first_order then 'new' else 'returning' end customer_type, count(*) orders, cast(sum(net_revenue_amount) / count(*) as decimal(12,2)) aov
from edp_beta_gold.fact_orders where counts_for_revenue and customer_key <> 'unknown'
group by 1 order by 1
```

| customer_type | orders | aov |
|---|---|---|
| new | 5595 | 114.88 |
| returning | 4936 | 116.78 |

### Q5 payment method mix and failed payment rate

```sql
select payment_method_code, count(*) payments, cast(100.0 * count(*) / sum(count(*)) over () as decimal(5,2)) share_pct, cast(100.0 * sum(case when is_failed then 1 else 0 end) / count(*) as decimal(5,2)) failed_pct
from edp_beta_gold.fact_payments group by 1 order by payments desc
```

| payment_method_code | payments | share_pct | failed_pct |
|---|---|---|---|
| DC | 2354 | 20.57 | 3.78 |
| GC | 2279 | 19.91 | 2.81 |
| PP | 2278 | 19.91 | 3.29 |
| CC | 2278 | 19.91 | 3.78 |
| AP | 2255 | 19.70 | 3.59 |

### Q6 order lifecycle: shipped, delivered, cancelled, days to deliver

```sql
select count(*) orders, cast(100.0 * sum(case when is_shipped then 1 else 0 end) / count(*) as decimal(5,2)) shipped_pct, cast(100.0 * sum(case when is_delivered then 1 else 0 end) / count(*) as decimal(5,2)) delivered_pct, cast(100.0 * sum(case when is_cancelled then 1 else 0 end) / count(*) as decimal(5,2)) cancelled_pct, cast(avg(days_to_deliver) as decimal(5,2)) avg_days_to_deliver
from edp_beta_gold.fact_orders where not is_test
```

| orders | shipped_pct | delivered_pct | cancelled_pct | avg_days_to_deliver |
|---|---|---|---|---|
| 11006 | 75.15 | 36.43 | 3.71 | 3.18 |

### Q7 return rate by category, weekly

```sql
with sold as (
  select w.week_start_date, p.category, count(*) lines_sold
  from edp_beta_gold.fact_order_items i join edp_beta_gold.dim_product p on p.product_key = i.product_key join edp_beta_gold.dim_date w on w.calendar_date = i.order_date
  where not i.is_test_order group by 1, 2),
returned as (
  select w.week_start_date, p.category, count(*) lines_returned
  from edp_beta_gold.fact_returns r join edp_beta_gold.dim_product p on p.product_key = r.product_key join edp_beta_gold.dim_date w on w.calendar_date = r.return_date
  group by 1, 2)
select s.week_start_date, s.category, s.lines_sold, coalesce(r.lines_returned, 0) lines_returned, cast(100.0 * coalesce(r.lines_returned, 0) / s.lines_sold as decimal(5,2)) return_rate_pct
from sold s left join returned r on r.week_start_date = s.week_start_date and r.category = s.category
order by s.week_start_date desc, return_rate_pct desc limit 10
```

| week_start_date | category | lines_sold | lines_returned | return_rate_pct |
|---|---|---|---|---|
| 2026-10-05 | unknown | 9 | 1 | 11.11 |
| 2026-10-05 | toys | 1053 | 4 | 0.38 |
| 2026-10-05 | sports | 758 | 2 | 0.26 |
| 2026-10-05 | apparel | 818 | 2 | 0.24 |
| 2026-10-05 | grocery | 705 | 1 | 0.14 |
| 2026-10-05 | electronics | 747 | 1 | 0.13 |
| 2026-10-05 | home | 832 | 1 | 0.12 |
| 2026-10-05 | beauty | 925 | 1 | 0.11 |
| 2026-10-05 | books | 1228 | 0 | 0.00 |
| 2026-09-28 | grocery | 1891 | 1 | 0.05 |

### Q8 repeat purchase within 30 days of the first order

```sql
with firsts as (
  select customer_id, order_date first_date from edp_beta_gold.fact_orders where is_first_order),
repeat as (
  select f.customer_id, max(case when o.order_date > f.first_date and o.order_date <= date_add('day', 30, f.first_date) then 1 else 0 end) repeated
  from firsts f join edp_beta_gold.fact_orders o on o.customer_id = f.customer_id and not o.is_test group by 1)
select count(*) customers_with_first_order, sum(repeated) repeated_within_30d, cast(100.0 * sum(repeated) / count(*) as decimal(5,2)) repeat_pct,
  (select count(*) from firsts where first_date <= date_add('day', -30, (select max(order_date) from edp_beta_gold.fact_orders))) customers_with_full_30d_window
from repeat
```

| customers_with_first_order | repeated_within_30d | repeat_pct | customers_with_full_30d_window |
|---|---|---|---|
| 5850 | 2645 | 45.21 | 0 |

Notes
- Q2, Q3 and Q7 include the `unknown` category (products deleted from the catalog); Q3 leaves the unknown product out.
- Q7 is returned lines over lines sold in the same week; the week of 28 Sep holds only 4 days of the data.
- Q8: the data is 6 days long, so no customer has a full 30-day window yet (`customers_with_full_30d_window` = 0);
  the 45.21% is repeat purchase within the days available, not a 30-day rate.
- Aggregates named in the questions (`agg_daily_sales_by_category`, `agg_weekly_returns_by_product`) are not built yet.
