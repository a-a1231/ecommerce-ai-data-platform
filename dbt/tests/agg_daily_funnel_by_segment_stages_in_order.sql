{{ config(severity='warn') }}
-- Warn (not fail) for every row where a later stage has more sessions than an earlier one:
-- the order must be order <= checkout <= add_cart <= view. A session can lose its early events
-- (late or dropped), so this is a warning.
select *
from {{ ref('agg_daily_funnel_by_segment') }}
where order_sessions > checkout_sessions
   or checkout_sessions > add_cart_sessions
   or add_cart_sessions > view_sessions
