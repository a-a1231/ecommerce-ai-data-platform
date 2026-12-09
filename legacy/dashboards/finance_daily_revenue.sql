-- Team:    Finance
-- Owner:   Marcus Hale (finance-analytics)
-- Purpose: Daily revenue for the finance dashboard
-- Last edited: 2024-03-18
SELECT
    date(at_timezone(p.payment_ts, 'America/New_York')) AS revenue_date,
    round(sum(p.amount), 2)                              AS revenue
FROM (
    SELECT *,
           row_number() OVER (PARTITION BY payment_id ORDER BY _change_ts DESC, _seq DESC) AS rn
    FROM edp_beta_bronze.payments
) p
WHERE p.rn = 1
  AND p._op <> 'D'
  AND p.payment_status IN ('captured', 'refunded')
GROUP BY 1
ORDER BY 1;
