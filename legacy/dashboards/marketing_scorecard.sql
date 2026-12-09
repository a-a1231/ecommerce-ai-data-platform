-- Team:    Marketing
-- Owner:   Jordan Ellis (growth-marketing)
-- Purpose: Daily revenue, orders and AOV for the campaign scorecard
-- Last edited: 2024-01-29
SELECT
    date(o.order_ts)                                   AS order_date,
    round(sum(o.total_amount), 2)                      AS revenue,
    count(*)                                           AS orders,
    round(sum(o.total_amount) / count(*), 2)           AS aov
FROM edp_beta_bronze.orders o
WHERE o.ord_sts_cd <> 'X'
GROUP BY 1
ORDER BY 1;
