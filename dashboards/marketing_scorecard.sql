-- Team:    Marketing
-- Owner:   Jordan Ellis (growth-marketing)
-- Purpose: Daily revenue, orders and AOV for the campaign scorecard
-- Last edited: 2026-12-09 (reads Gold; rules live in dbt)
SELECT
    order_day AS order_date,
    revenue,
    orders,
    aov
FROM edp_beta_gold.daily_revenue
ORDER BY 1;