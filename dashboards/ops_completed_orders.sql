-- Team:    Operations
-- Owner:   Priya Nair (fulfilment-ops)
-- Purpose: Completed orders per day for the warehouse board
-- Last edited: 2026-12-09 (reads Gold; rules live in dbt)
SELECT
    delivery_day AS completed_date,
    count(*)     AS completed_orders
FROM edp_beta_gold.completed_orders
GROUP BY delivery_day
ORDER BY 1;