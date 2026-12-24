# Data model (Gold) and two showcase queries

Gold is the dbt project (`dbt/models`). Every Gold model is an Iceberg table rebuilt in full on each run, into the colour that is not live; the views in `edp_<stage>_gold` switch only when every test passes. History is therefore kept in one place: the SCD2 snapshot `snap_customers`.

## Diagram

```mermaid
erDiagram
    dim_customer ||--o{ fact_orders : customer_key
    dim_customer ||--o{ fact_order_items : customer_key
    dim_customer ||--o{ fact_returns : customer_key
    dim_product ||--o{ fact_order_items : product_key
    dim_product ||--o{ fact_returns : product_key
    dim_product ||--o{ agg_weekly_returns_by_product : product_key
    dim_date ||--o{ fact_orders : "order_date"
    dim_date ||--o{ fact_order_items : "order_date"
    dim_date ||--o{ fact_returns : "return_date"
    dim_date ||--o{ fact_payments : "payment_date"
    fact_orders ||--|{ fact_order_items : order_id
    fact_orders ||--o{ fact_payments : order_id
    fact_order_items ||--o| fact_returns : order_item_id
    dim_customer {
        string customer_key PK "one version"
        string customer_id
        timestamp valid_from
        timestamp valid_to
        boolean is_current
    }
    dim_product {
        string product_key PK
        bigint product_id
        string category
    }
    dim_date {
        date calendar_date PK
    }
    fact_orders {
        bigint order_id PK
        string customer_key FK
        date order_date
        decimal net_revenue_amount
        boolean counts_for_revenue
    }
    fact_order_items {
        bigint order_item_id PK
        bigint order_id FK
        string product_key FK
        decimal line_amount
    }
    fact_payments {
        bigint payment_id PK
        bigint order_id FK
        decimal payment_amount
        decimal refund_amount
    }
    fact_returns {
        bigint return_id PK
        bigint order_item_id FK
        date return_date
        decimal refund_amount
    }
    agg_weekly_returns_by_product {
        date week_start_date PK
        string product_key PK
        double return_rate
    }
```

## Tables

| Table | Grain (one row per) | Key | Important columns | History |
|---|---|---|---|---|
| `dim_customer` | customer **version** | `customer_key` = md5(customer_id, dbt_valid_from) | region, segment, account_status, valid_from, valid_to, is_current. No name or email | SCD2 (below) |
| `dim_product` | product | `product_key` | category, price, brand, is_active | current only; a deleted product leaves, facts then point at `unknown` |
| `dim_date` | calendar day (New York) | `calendar_date` | week, month, is_business_day | static, 2024 to 2027 |
| `fact_orders` | order | `order_id` | order_date, net_revenue_amount, counts_for_revenue, is_first_order, delivery dates | current state of the order |
| `fact_order_items` | order line | `order_item_id` | quantity, line_amount, product_key | current state |
| `fact_payments` | payment | `payment_id` | payment_status, payment_amount, refund_amount | current state |
| `fact_returns` | returned order line | `return_id` | return_type, return_reason, refund_amount (null until paid) | current state |
| `order_revenue` | order | `order_id` | net_revenue: the one definition of revenue | current state |
| `completed_orders` | completed order | `order_id` | delivery_day, total_paid, total_refunded | current state |
| `daily_revenue` | order day | `order_day` | revenue, orders, aov | restated when past orders change |
| `agg_daily_sales_by_category` | day x category | both | orders, units, revenue_amount (before refunds) | restated |
| `agg_weekly_returns_by_product` | sales week x product | both | units_sold, units_returned, return_rate | old weeks grow as late returns arrive |
| `agg_daily_funnel_by_device` | day x device | both | sessions per stage, conversions | rebuilt from events |
| `agg_daily_funnel_by_segment` | day x device x category x region | all four | the same, per segment | rebuilt from events |
| `dq_history`, `dq_daily` | rule per run; day x layer x level | | outcomes, pass rate | accumulates |

### dim_customer: current against history

- A change in `updated_at` closes a version (`valid_to`) and opens a new one; `is_current` marks the latest.
- The first version is valid from 1970, so an order placed before the snapshot first saw the customer still finds a key.
- Facts store the `customer_key` that was valid **when the event happened**: join on `customer_key` for "as it was then", or on `customer_id` with `is_current` for "as it is now".
- `unknown` members (customer and product) keep fact keys non-null.
- State on 19 Dec 2026: 8,130 rows, all current. No customer has changed since the first snapshot, so the history mechanism exists but holds no closed version yet.

> **At production scale**
> 1. **This build:** about 11,000 orders and 8,129 customers; full rebuild of all Gold in minutes; one SCD2 dimension.
> 2. **At 100× volume or with a team:** billions of order lines over years; many slowly changing dimensions; a modelled serving layer in Redshift.
> 3. **Downstream:** incremental models keyed by date partition, late-arriving dimension handling, `product_key` versions, backfills as planned jobs.
> 4. **Earlier decisions that would change:** full rebuild (decision 6A); current-only `dim_product` (a price or category change rewrites history today); md5 string keys (integer or hash-distributed keys).

## Showcase queries

Run on beta on 19 Dec 2026 against the live Gold views. Both return aggregates only and count only orders that count for revenue. The SQL takes the stage's database as `{database}`.

### 1. First against repeat orders (window functions)

File: `sql/showcase/first_vs_repeat_orders.sql`. `row_number` numbers each customer's orders, `lag` gives the time since the previous one, and `sum(...) over (partition by order_date)` turns counts into a share of the day.

```sql
-- Showcase 1 (window functions): first vs repeat orders, per order day.
-- {database} = the stage's Gold database, for example edp_beta_gold. Read-only; returns aggregates only.
-- Counts only orders that count for revenue (docs/design.md section 1); blank customer_id is left out.
with counted as (
    -- grain: one row per counted order, numbered within its customer
    select
        order_id,
        order_date,
        net_revenue_amount,
        row_number() over (partition by customer_id order by order_ts, order_id) as order_number,
        date_diff(
            'hour',
            lag(order_ts) over (partition by customer_id order by order_ts, order_id),
            order_ts
        ) as hours_since_previous
    from {database}.fact_orders
    where counts_for_revenue and coalesce(trim(customer_id), '') <> ''
),

daily as (
    -- grain: one row per order day x order kind
    select
        order_date,
        if(order_number = 1, 'first', 'repeat') as order_kind,
        count(*) as orders,
        sum(net_revenue_amount) as revenue,
        approx_percentile(hours_since_previous, 0.5) as median_hours_since_previous
    from counted
    group by 1, 2
)

select
    order_date,
    order_kind,
    orders,
    cast(revenue as decimal(18, 2)) as revenue,
    round(100.0 * orders / sum(orders) over (partition by order_date), 1) as pct_of_day_orders,
    median_hours_since_previous
from daily
order by order_date, order_kind
```

Result (1.2 s, 127 KB scanned):

| Order day | First orders | Repeat orders | Repeat share | Repeat revenue | Median hours since previous |
|---|---:|---:|---:|---:|---:|
| 09-30 (partial) | 67 | 3 | 4.3% | 363 | 0 |
| 10-01 | 1,646 | 303 | 15.5% | 33,928 | 3 |
| 10-02 | 1,297 | 627 | 32.6% | 77,206 | 13 |
| 10-03 | 984 | 852 | 46.4% | 100,402 | 22 |
| 10-04 | 808 | 1,072 | 57.0% | 122,797 | 29 |
| 10-05 | 362 | 562 | 60.8% | 60,626 | 44 |
| 10-06 | 574 | 1,394 | 70.8% | 166,646 | 50 |

Reading: the repeat share rises mostly because "first" means first in the loaded data. With 7 days of history, every customer looks new on day one. It is not a business trend.

### 2. Daily cohort retention (CTEs)

File: `sql/showcase/daily_cohort_retention.sql`. One CTE reduces orders to customer-days, one finds each customer's cohort (first day), one counts who came back N days later, and the last divides by the cohort size.

```sql
-- Showcase 2 (cohort / retention with CTEs): of the customers whose first counted order was on day D,
-- what share ordered again on day D+1, D+2, ...
-- {database} = the stage's Gold database, for example edp_beta_gold. Read-only; returns aggregates only.
-- Daily cohorts, because the loaded history is only days long (weekly or monthly at real scale).
with customer_days as (
    -- grain: one row per customer per day with a counted order
    select distinct customer_id, order_date
    from {database}.fact_orders
    where counts_for_revenue and coalesce(trim(customer_id), '') <> ''
),

cohorts as (
    -- grain: one row per customer
    select customer_id, min(order_date) as cohort_date
    from customer_days
    group by customer_id
),

sizes as (
    -- grain: one row per cohort
    select cohort_date, count(*) as cohort_customers
    from cohorts
    group by cohort_date
),

activity as (
    -- grain: one row per cohort x days after the first order
    select
        c.cohort_date,
        date_diff('day', c.cohort_date, d.order_date) as days_after,
        count(*) as active_customers
    from cohorts as c
    inner join customer_days as d on d.customer_id = c.customer_id
    group by 1, 2
)

select
    a.cohort_date,
    s.cohort_customers,
    a.days_after,
    a.active_customers,
    round(100.0 * a.active_customers / s.cohort_customers, 1) as retention_pct
from activity as a
inner join sizes as s on s.cohort_date = a.cohort_date
where a.days_after > 0
order by a.cohort_date, a.days_after
```

Result (1.2 s, 68 KB scanned), percent of the cohort ordering again N days later:

| Cohort | Customers | D+1 | D+2 | D+3 | D+4 | D+5 | D+6 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 09-30 | 67 | 13.4 | 25.4 | 22.4 | 22.4 | 9.0 | 20.9 |
| 10-01 | 1,646 | 19.4 | 18.3 | 20.0 | 9.2 | 21.0 | |
| 10-02 | 1,297 | 19.3 | 19.7 | 10.0 | 21.0 | | |
| 10-03 | 984 | 18.6 | 10.9 | 20.7 | | | |
| 10-04 | 808 | 10.1 | 20.5 | | | | |
| 10-05 | 362 | 24.0 | | | | | |

Reading: retention sits near 20% on most days and near 10% on one calendar day (10-05) across cohorts, so that day is different, not the cohorts (924 counted orders that day, against about 1,900 on the days around it). The data is synthetic, so no business conclusion follows.

> **At production scale**
> 1. **This build:** daily cohorts over 7 days; a few hundred KB scanned.
> 2. **At 100× volume or with a team:** weekly or monthly cohorts over years.
> 3. **Downstream:** the query would be a materialized or incremental model, partition-pruned, not an ad hoc scan.
> 4. **Earlier decisions that would change:** computing cohorts on demand from `fact_orders`.
