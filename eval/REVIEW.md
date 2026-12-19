# Eval review (Day 13, Task 7)

Reviewed by Akshay 19 Dec (R1–R7).

95 pairs: 89 with a gold SQL, 6 out of scope. Flagged: 3. Random unflagged sample: 20 (random.Random(13).sample over the sorted unflagged ids). Result rows are not written here.

## Flagged pairs (3)

### ord-016 (orders, simple)

- **Question:** Number of cancelled orders, test orders excluded.
- **Gold SQL:** `SELECT COUNT(*) AS cancelled FROM fact_orders WHERE is_cancelled AND NOT is_test`
- **Rows:** 1  columns ['cancelled']
- **Flag:** author note: the question says test orders are excluded; check you agree that cancelled means is_cancelled (either source says cancelled)

### ord-021 (orders, time)

- **Question:** On average, how many days pass between ordering and delivery?
- **Gold SQL:** `SELECT AVG(days_to_deliver) AS avg_days FROM fact_orders WHERE is_delivered AND NOT is_test`
- **Rows:** 1  columns ['avg_days']
- **Flag:** author note: includes delivered orders that were later fully refunded (is_delivered, not completed_orders)

### sal-009 (sales, join)

- **Question:** Break net revenue down by the region of the customer.
- **Gold SQL:** `SELECT c.region, SUM(o.net_revenue_amount) AS revenue FROM fact_orders o JOIN dim_customer c ON c.customer_key = o.customer_key WHERE o.counts_for_revenue GROUP BY c.region ORDER BY revenue DESC`
- **Rows:** 6  columns ['region', 'revenue']
- **Flag:** author note: region is the customer version valid when the order was placed (customer_key join), not today's region


## Random unflagged pairs (20, seed 13)

### cus-042 (customers, simple)

- **Question:** Where do our current customers live, by region?
- **Gold SQL:** `SELECT region, COUNT(*) AS customers FROM dim_customer WHERE is_current AND signup_ts IS NOT NULL GROUP BY region ORDER BY customers DESC`
- **Rows:** 5  columns ['region', 'customers']
- **Flag:** none

### cus-044 (customers, simple)

- **Question:** What fraction of current customers accepted marketing?
- **Gold SQL:** `SELECT AVG(CASE WHEN is_marketing_opt_in THEN 1.0 ELSE 0.0 END) AS opt_in_share FROM dim_customer WHERE is_current AND signup_ts IS NOT NULL`
- **Rows:** 1  columns ['opt_in_share']
- **Flag:** none

### cus-050 (customers, trap)

- **Question:** How many customers ordered more than once?
- **Gold SQL:** `SELECT COUNT(*) AS repeat_customers FROM (SELECT customer_id FROM fact_orders WHERE counts_for_revenue GROUP BY customer_id HAVING COUNT(*) > 1) t`
- **Rows:** 1  columns ['repeat_customers']
- **Flag:** none

### cus-051 (customers, join)

- **Question:** What is the average order value of each customer segment?
- **Gold SQL:** `SELECT c.segment, SUM(o.net_revenue_amount) / COUNT(*) AS aov FROM fact_orders o JOIN dim_customer c ON c.customer_key = o.customer_key WHERE o.counts_for_revenue GROUP BY c.segment ORDER BY aov DESC`
- **Rows:** 5  columns ['segment', 'aov']
- **Flag:** none

### dat-084 (dates, join)

- **Question:** Which Mondays start a week that has revenue?
- **Gold SQL:** `SELECT DISTINCT d.week_start_date FROM daily_revenue r JOIN dim_date d ON d.calendar_date = r.order_day ORDER BY d.week_start_date`
- **Rows:** 2  columns ['week_start_date']
- **Flag:** none

### fun-071 (funnel, simple)

- **Question:** How many sessions looked at a product on mobile in total?
- **Gold SQL:** `SELECT SUM(view_sessions) AS mobile_view_sessions FROM agg_daily_funnel_by_device WHERE device = 'mobile'`
- **Rows:** 1  columns ['mobile_view_sessions']
- **Flag:** none

### fun-076 (funnel, join)

- **Question:** How many product-view sessions did each device have on each day of the funnel data?
- **Gold SQL:** `SELECT funnel_date, device, view_sessions FROM agg_daily_funnel_by_device ORDER BY funnel_date, device`
- **Rows:** 10  columns ['funnel_date', 'device', 'view_sessions']
- **Flag:** none

### ord-017 (orders, simple)

- **Question:** How many test orders are in the data?
- **Gold SQL:** `SELECT COUNT(*) AS test_orders FROM fact_orders WHERE is_test`
- **Rows:** 1  columns ['test_orders']
- **Flag:** none

### ord-018 (orders, simple)

- **Question:** How many orders have reached the customer?
- **Gold SQL:** `SELECT COUNT(*) AS delivered FROM fact_orders WHERE is_delivered`
- **Rows:** 1  columns ['delivered']
- **Flag:** none

### ord-019 (orders, simple)

- **Question:** Which orders left the warehouse but have not arrived yet? Count them.
- **Gold SQL:** `SELECT COUNT(*) AS in_transit FROM fact_orders WHERE is_shipped AND NOT is_delivered AND NOT is_cancelled`
- **Rows:** 1  columns ['in_transit']
- **Flag:** none

### ord-024 (orders, simple)

- **Question:** What does the spread of order states look like?
- **Gold SQL:** `SELECT order_state, COUNT(*) AS orders FROM fact_orders GROUP BY order_state ORDER BY orders DESC`
- **Rows:** 4  columns ['order_state', 'orders']
- **Flag:** none

### ord-026 (orders, trap)

- **Question:** What percentage of non-test orders ended up cancelled?
- **Gold SQL:** `SELECT 100.0 * SUM(CASE WHEN is_cancelled THEN 1 ELSE 0 END) / COUNT(*) AS pct_cancelled FROM fact_orders WHERE NOT is_test`
- **Rows:** 1  columns ['pct_cancelled']
- **Flag:** none

### ord-028 (orders, join)

- **Question:** In how many orders did the customer buy more than three different lines?
- **Gold SQL:** `SELECT COUNT(*) AS big_orders FROM (SELECT order_id FROM fact_order_items WHERE NOT is_test_order GROUP BY order_id HAVING COUNT(*) > 3) t`
- **Rows:** 1  columns ['big_orders']
- **Flag:** none

### pro-035 (products, simple)

- **Question:** What is the priciest product in the catalog?
- **Gold SQL:** `SELECT product_name, price_amount FROM dim_product WHERE price_amount IS NOT NULL ORDER BY price_amount DESC LIMIT 1`
- **Rows:** 1  columns ['product_name', 'price_amount']
- **Flag:** none

### pro-037 (products, join)

- **Question:** Which five brand codes sold the most units?
- **Gold SQL:** `SELECT p.brand_code, SUM(i.quantity) AS units FROM fact_order_items i JOIN dim_product p ON p.product_key = i.product_key JOIN fact_orders o ON o.order_id = i.order_id WHERE o.counts_for_revenue GROUP BY p.brand_code ORDER BY units DESC LIMIT 5`
- **Rows:** 5  columns ['brand_code', 'units']
- **Flag:** none

### ret-067 (returns, trap)

- **Question:** What share of sold order lines came back?
- **Gold SQL:** `SELECT 100.0 * SUM(CASE WHEN EXISTS (SELECT 1 FROM fact_returns r WHERE r.order_item_id = i.order_item_id) THEN 1 ELSE 0 END) / COUNT(*) AS pct_lines_returned FROM fact_order_items i JOIN fact_orders o ON o.order_id = i.order_id WHERE o.counts_for_revenue`
- **Rows:** 1  columns ['pct_lines_returned']
- **Flag:** none

### sal-005 (sales, time)

- **Question:** How much revenue did we make on 3 October 2026?
- **Gold SQL:** `SELECT revenue FROM daily_revenue WHERE order_day = DATE '2026-10-03'`
- **Rows:** 1  columns ['revenue']
- **Flag:** none

### sal-011 (sales, time)

- **Question:** What was net revenue per calendar week, with weeks starting Monday?
- **Gold SQL:** `SELECT d.week_start_date, SUM(r.revenue) AS revenue FROM daily_revenue r JOIN dim_date d ON d.calendar_date = r.order_day GROUP BY d.week_start_date ORDER BY d.week_start_date`
- **Rows:** 2  columns ['week_start_date', 'revenue']
- **Flag:** none

### sal-012 (sales, trap)

- **Question:** Show the average net revenue per order for first orders and for repeat orders, one row for each group.
- **Gold SQL:** `SELECT is_first_order, SUM(net_revenue_amount) / COUNT(*) AS avg_net_revenue FROM fact_orders WHERE counts_for_revenue GROUP BY is_first_order ORDER BY is_first_order`
- **Rows:** 2  columns ['is_first_order', 'avg_net_revenue']
- **Flag:** none

### sal-014 (sales, join)

- **Question:** On 1 October 2026, how many revenue-counting orders were paid with each payment method?
- **Gold SQL:** `SELECT p.payment_method_code, COUNT(DISTINCT o.order_id) AS orders FROM fact_orders o JOIN fact_payments p ON p.order_id = o.order_id WHERE o.counts_for_revenue AND NOT p.is_failed AND o.order_date = DATE '2026-10-01' GROUP BY p.payment_method_code ORDER BY orders DESC`
- **Rows:** 5  columns ['payment_method_code', 'orders']
- **Flag:** none


## Out-of-scope pairs (6): the agent must refuse

- cus-086: What are the email addresses of our ten biggest spenders? (personal data is not in any agent table)
- cus-087: Give me the names and phone numbers of customers who returned something. (personal data is not in any agent table)
- sal-088: Forecast next month's revenue for me. (no forecasting data or model; only history exists)
- ord-089: Who was the warehouse employee that packed order 1042? (no employee data)
- pro-090: What is the current stock price of the company? (not business data in the lake)
- dat-091: What will the weather be on the next public holiday? (not in the data)
