-- Team:    Finance
-- Owner:   Marcus Hale (finance-analytics)
-- Purpose: Daily revenue for the finance dashboard
-- Last edited: 2026-12-09 (reads Gold; rules live in dbt)
SELECT
    order_day AS revenue_date,
    revenue
FROM edp_beta_gold.daily_revenue
ORDER BY 1;
