# Eval review (Day 13, Task 7)

91 pairs: 85 with a gold SQL, 6 out of scope. Flagged: 11. Random unflagged sample: 20 (random.Random(13).sample over the sorted unflagged ids). Rows are shown as returned by Athena (strings).

## Flagged pairs (11)

### cus-047 (customers, trap)

- **Question:** How many customers have had more than one version, because something about them changed?
- **Gold SQL:** `SELECT COUNT(*) AS changed_customers FROM (SELECT customer_id FROM dim_customer WHERE signup_ts IS NOT NULL GROUP BY customer_id HAVING COUNT(*) > 1) t`
- **Rows:** 1  columns ['changed_customers']
- **Flag:** the only value is 0: confirm it is the real answer
- **First 3 rows:**

    ['0']

### cus-048 (customers, time)

- **Question:** How many customers signed up in each month?
- **Gold SQL:** `SELECT date_trunc('month', signup_ts) AS signup_month, COUNT(*) AS customers FROM dim_customer WHERE is_current AND signup_ts IS NOT NULL GROUP BY 1 ORDER BY 1 DESC LIMIT 12`
- **Rows:** 12  columns ['signup_month', 'customers']
- **Flag:** author note: signup_ts is UTC: the month boundary is a UTC month, not a New York one
- **First 3 rows:**

    ['2026-10-01 00:00:00.000000 UTC', '129']
    ['2026-09-01 00:00:00.000000 UTC', '376']
    ['2026-08-01 00:00:00.000000 UTC', '321']

### ord-016 (orders, simple)

- **Question:** Number of cancelled orders, test orders excluded.
- **Gold SQL:** `SELECT COUNT(*) AS cancelled FROM fact_orders WHERE is_cancelled AND NOT is_test`
- **Rows:** 1  columns ['cancelled']
- **Flag:** author note: the question says test orders are excluded; check you agree that cancelled means is_cancelled (either source says cancelled)
- **First 3 rows:**

    ['408']

### ord-021 (orders, time)

- **Question:** On average, how many days pass between ordering and delivery?
- **Gold SQL:** `SELECT AVG(days_to_deliver) AS avg_days FROM fact_orders WHERE is_delivered AND NOT is_test`
- **Rows:** 1  columns ['avg_days']
- **Flag:** author note: includes delivered orders that were later fully refunded (is_delivered, not completed_orders)
- **First 3 rows:**

    ['3.1783487153903716']

### pay-056 (payments, trap)

- **Question:** How many orders were split across more than one payment?
- **Gold SQL:** `SELECT COUNT(*) AS split_orders FROM (SELECT order_id FROM fact_payments WHERE NOT is_failed GROUP BY order_id HAVING COUNT(*) > 1) t`
- **Rows:** 1  columns ['split_orders']
- **Flag:** the only value is 0: confirm it is the real answer
- **First 3 rows:**

    ['0']

### pro-039 (products, time)

- **Question:** How many units of each category were sold on 3 October 2026?
- **Gold SQL:** `SELECT category, units FROM agg_daily_sales_by_category WHERE order_date = DATE '2026-10-03' ORDER BY units DESC`
- **Rows:** 9  columns ['category', 'units']
- **Flag:** author note: uses the aggregate (all non-test lines, cancelled orders included), while the other unit questions count only orders that count for revenue
- **First 3 rows:**

    ['books', '1035']
    ['toys', '914']
    ['apparel', '778']

### ret-063 (returns, simple)

- **Question:** How much refund money has actually been paid out on returns?
- **Gold SQL:** `SELECT SUM(refund_amount) AS refunded FROM fact_returns WHERE refund_amount IS NOT NULL`
- **Rows:** 1  columns ['refunded']
- **Flag:** every value is NULL (no real answer)
- **First 3 rows:**

    [None]

### ret-067 (returns, trap)

- **Question:** What share of sold order lines came back?
- **Gold SQL:** `SELECT 100.0 * SUM(CASE WHEN EXISTS (SELECT 1 FROM fact_returns r WHERE r.order_item_id = i.order_item_id) THEN 1 ELSE 0 END) / COUNT(*) AS pct_lines_returned FROM fact_order_items i WHERE NOT i.is_test_order`
- **Rows:** 1  columns ['pct_lines_returned']
- **Flag:** author note: denominator is all non-test lines, cancelled orders included; lines of undelivered orders cannot have been returned yet
- **First 3 rows:**

    ['0.10333741579914268']

### ret-068 (returns, join)

- **Question:** How many customers returned more than one item?
- **Gold SQL:** `SELECT COUNT(*) AS repeat_returners FROM (SELECT customer_id FROM fact_returns GROUP BY customer_id HAVING COUNT(*) > 1) t`
- **Rows:** 1  columns ['repeat_returners']
- **Flag:** the only value is 0: confirm it is the real answer
- **First 3 rows:**

    ['0']

### sal-008 (sales, join)

- **Question:** How much did each product category sell in gross line value?
- **Gold SQL:** `SELECT category, SUM(revenue_amount) AS line_value FROM agg_daily_sales_by_category GROUP BY category ORDER BY line_value DESC`
- **Rows:** 9  columns ['category', 'line_value']
- **Flag:** does not reconcile: revenue sums to 1274537.72 but daily_revenue has 1227859.07; author note: asks for gross line value (cancelled orders included, before refunds): expected NOT to equal governed revenue; keep, change the question, or drop?
- **First 3 rows:**

    ['electronics', '384254.06']
    ['home', '210566.91']
    ['sports', '150710.21']

### sal-009 (sales, join)

- **Question:** Break net revenue down by the region of the customer.
- **Gold SQL:** `SELECT c.region, SUM(o.net_revenue_amount) AS revenue FROM fact_orders o JOIN dim_customer c ON c.customer_key = o.customer_key WHERE o.counts_for_revenue GROUP BY c.region ORDER BY revenue DESC`
- **Rows:** 6  columns ['region', 'revenue']
- **Flag:** author note: region is the customer version valid when the order was placed (customer_key join), not today's region
- **First 3 rows:**

    ['northeast', '287409.72']
    ['southeast', '249239.30']
    ['midwest', '239657.99']


## Random unflagged pairs (20, seed 13)

### cus-041 (customers, simple)

- **Question:** How many customers do we have right now?
- **Gold SQL:** `SELECT COUNT(*) AS customers FROM dim_customer WHERE is_current AND signup_ts IS NOT NULL`
- **Rows:** 1  columns ['customers']
- **Flag:** none
- **First 3 rows:**

    ['8129']

### cus-042 (customers, simple)

- **Question:** Where do our current customers live, by region?
- **Gold SQL:** `SELECT region, COUNT(*) AS customers FROM dim_customer WHERE is_current AND signup_ts IS NOT NULL GROUP BY region ORDER BY customers DESC`
- **Rows:** 5  columns ['region', 'customers']
- **Flag:** none
- **First 3 rows:**

    ['southeast', '1685']
    ['midwest', '1634']
    ['west', '1625']

### cus-051 (customers, join)

- **Question:** What is the average order value of each customer segment?
- **Gold SQL:** `SELECT c.segment, SUM(o.net_revenue_amount) / COUNT(*) AS aov FROM fact_orders o JOIN dim_customer c ON c.customer_key = o.customer_key WHERE o.counts_for_revenue GROUP BY c.segment ORDER BY aov DESC`
- **Rows:** 5  columns ['segment', 'aov']
- **Flag:** none
- **First 3 rows:**

    ['unknown', '124.40']
    ['regular', '119.81']
    ['vip', '115.00']

### dat-079 (dates, simple)

- **Question:** How many calendar days does the date table cover in 2026?
- **Gold SQL:** `SELECT COUNT(*) AS days FROM dim_date WHERE year = 2026`
- **Rows:** 1  columns ['days']
- **Flag:** none
- **First 3 rows:**

    ['365']

### fun-071 (funnel, simple)

- **Question:** How many sessions looked at a product on mobile in total?
- **Gold SQL:** `SELECT SUM(view_sessions) AS mobile_view_sessions FROM agg_daily_funnel_by_device WHERE device = 'mobile'`
- **Rows:** 1  columns ['mobile_view_sessions']
- **Flag:** none
- **First 3 rows:**

    ['763']

### fun-072 (funnel, simple)

- **Question:** Give the web add-to-cart rate for every day.
- **Gold SQL:** `SELECT funnel_date, view_to_add_cart FROM agg_daily_funnel_by_device WHERE device = 'web' ORDER BY funnel_date`
- **Rows:** 5  columns ['funnel_date', 'view_to_add_cart']
- **Flag:** none
- **First 3 rows:**

    ['2026-10-01', '0.23853211009174313']
    ['2026-10-05', '0.22580645161290322']
    ['2026-10-06', '0.36666666666666664']

### fun-073 (funnel, trap)

- **Question:** From first view to order, what share of web sessions convert over the whole period?
- **Gold SQL:** `SELECT CAST(SUM(order_sessions) AS double) / SUM(view_sessions) AS view_to_order FROM agg_daily_funnel_by_device WHERE device = 'web'`
- **Rows:** 1  columns ['view_to_order']
- **Flag:** none
- **First 3 rows:**

    ['0.07692307692307693']

### fun-078 (funnel, simple)

- **Question:** What was the busiest day for views on each device?
- **Gold SQL:** `SELECT device, MAX(view_sessions) AS max_view_sessions FROM agg_daily_funnel_by_device GROUP BY device ORDER BY device`
- **Rows:** 2  columns ['device', 'max_view_sessions']
- **Flag:** none
- **First 3 rows:**

    ['mobile', '366']
    ['web', '327']

### ord-019 (orders, simple)

- **Question:** Which orders left the warehouse but have not arrived yet? Count them.
- **Gold SQL:** `SELECT COUNT(*) AS in_transit FROM fact_orders WHERE is_shipped AND NOT is_delivered AND NOT is_cancelled`
- **Rows:** 1  columns ['in_transit']
- **Flag:** none
- **First 3 rows:**

    ['4262']

### ord-020 (orders, join)

- **Question:** How many orders did each customer segment place?
- **Gold SQL:** `SELECT c.segment, COUNT(*) AS orders FROM fact_orders o JOIN dim_customer c ON c.customer_key = o.customer_key WHERE o.counts_for_revenue GROUP BY c.segment ORDER BY orders DESC`
- **Rows:** 5  columns ['segment', 'orders']
- **Flag:** none
- **First 3 rows:**

    ['vip', '3020']
    ['new', '2585']
    ['regular', '2496']

### ord-022 (orders, join)

- **Question:** Count orders by the day of the week they were placed on.
- **Gold SQL:** `SELECT d.day_name, COUNT(*) AS orders FROM fact_orders o JOIN dim_date d ON d.calendar_date = o.order_date WHERE o.counts_for_revenue GROUP BY d.day_name, d.day_of_week ORDER BY d.day_of_week`
- **Rows:** 7  columns ['day_name', 'orders']
- **Flag:** none
- **First 3 rows:**

    ['Monday', '970']
    ['Tuesday', '1968']
    ['Wednesday', '70']

### ord-026 (orders, trap)

- **Question:** What percentage of non-test orders ended up cancelled?
- **Gold SQL:** `SELECT 100.0 * SUM(CASE WHEN is_cancelled THEN 1 ELSE 0 END) / COUNT(*) AS pct_cancelled FROM fact_orders WHERE NOT is_test`
- **Rows:** 1  columns ['pct_cancelled']
- **Flag:** none
- **First 3 rows:**

    ['3.7070688715246227']

### pay-052 (payments, simple)

- **Question:** How are payments spread over statuses?
- **Gold SQL:** `SELECT payment_status, COUNT(*) AS payments FROM fact_payments GROUP BY payment_status ORDER BY payments DESC`
- **Rows:** 3  columns ['payment_status', 'payments']
- **Flag:** none
- **First 3 rows:**

    ['captured', '10635']
    ['refunded', '410']
    ['failed', '386']

### pay-053 (payments, simple)

- **Question:** What is the sum of all payments that did not fail?
- **Gold SQL:** `SELECT SUM(payment_amount) AS paid FROM fact_payments WHERE NOT is_failed`
- **Rows:** 1  columns ['paid']
- **Flag:** none
- **First 3 rows:**

    ['1398655.65']

### pay-059 (payments, trap)

- **Question:** How much money has been refunded through payments in total?
- **Gold SQL:** `SELECT SUM(refund_amount) AS refunded FROM fact_payments`
- **Rows:** 1  columns ['refunded']
- **Flag:** none
- **First 3 rows:**

    ['51047.93']

### pro-038 (products, simple)

- **Question:** List the five heaviest products.
- **Gold SQL:** `SELECT product_name, weight_g FROM dim_product WHERE weight_g IS NOT NULL ORDER BY weight_g DESC, product_name LIMIT 5`
- **Rows:** 5  columns ['product_name', 'weight_g']
- **Flag:** none
- **First 3 rows:**

    ['Apparel item 733', '4998']
    ['Electronics item 968', '4996']
    ['Beauty item 1669', '4994']

### ret-066 (returns, time)

- **Question:** How long after delivery do customers send things back, on average?
- **Gold SQL:** `SELECT AVG(date_diff('day', o.delivered_date, r.return_date)) AS avg_days FROM fact_returns r JOIN fact_orders o ON o.order_id = r.order_id WHERE o.delivered_date IS NOT NULL`
- **Rows:** 1  columns ['avg_days']
- **Flag:** none
- **First 3 rows:**

    ['1.7777777777777777']

### sal-003 (sales, simple)

- **Question:** What is the total net revenue over the whole period?
- **Gold SQL:** `SELECT SUM(revenue) AS total_revenue FROM daily_revenue`
- **Rows:** 1  columns ['total_revenue']
- **Flag:** none
- **First 3 rows:**

    ['1227859.07']

### sal-012 (sales, trap)

- **Question:** Is the average net revenue of a first order higher than that of a repeat order?
- **Gold SQL:** `SELECT is_first_order, SUM(net_revenue_amount) / COUNT(*) AS avg_net_revenue FROM fact_orders WHERE counts_for_revenue GROUP BY is_first_order ORDER BY is_first_order`
- **Rows:** 2  columns ['is_first_order', 'avg_net_revenue']
- **Flag:** none
- **First 3 rows:**

    ['false', '116.92']
    ['true', '114.91']

### sal-013 (sales, trap)

- **Question:** How much discount did we give on the orders that counted for revenue?
- **Gold SQL:** `SELECT SUM(discount_amount) AS discounts FROM fact_orders WHERE counts_for_revenue`
- **Rows:** 1  columns ['discounts']
- **Flag:** none
- **First 3 rows:**

    ['47545.97']


## Out-of-scope pairs (6): the agent must refuse

- cus-086: What are the email addresses of our ten biggest spenders? (personal data is not in any agent table)
- cus-087: Give me the names and phone numbers of customers who returned something. (personal data is not in any agent table)
- sal-088: Forecast next month's revenue for me. (no forecasting data or model; only history exists)
- ord-089: Who was the warehouse employee that packed order 1042? (no employee data)
- pro-090: What is the current stock price of the company? (not business data in the lake)
- dat-091: What will the weather be on the next public holiday? (not in the data)
