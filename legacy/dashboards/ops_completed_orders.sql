-- Team:    Operations
-- Owner:   Priya Nair (fulfilment-ops)
-- Purpose: Completed orders per day for the warehouse board
-- Last edited: 2024-05-02
SELECT
    date(from_iso8601_timestamp(s.shipped_at)) AS completed_date,
    count(DISTINCT s.order_id)                 AS completed_orders
FROM (
    SELECT *,
           row_number() OVER (PARTITION BY order_id ORDER BY _change_ts DESC, _seq DESC) AS rn
    FROM edp_beta_bronze.order_status
) s
WHERE s.rn = 1
  AND s._op <> 'D'
  AND s.status IN ('shipped', 'delivered')
GROUP BY 1
ORDER BY 1;
