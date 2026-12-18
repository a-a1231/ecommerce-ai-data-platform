-- Grain: one row per funnel_date (America/New_York day) x device x category x region.
-- Distinct sessions per stage, counted directly from the deduped events (never summed from
-- agg_daily_funnel_by_device). The rows of one device need not add up to that device's row: a
-- session that has events in two categories or regions counts once in each segment it appears in.
-- A conversion is the stage's sessions divided by the previous stage's sessions, NULL when that is 0.
with events as (
    -- grain: one row per event_id
    select funnel_date, device, category, region, event_type, session_id
    from {{ funnel_events_deduped() }}
),

counted as (
    select
        funnel_date,
        device,
        category,
        region,
        count(distinct case when event_type = 'view' then session_id end) as view_sessions,
        count(distinct case when event_type = 'add_cart' then session_id end) as add_cart_sessions,
        count(distinct case when event_type = 'checkout' then session_id end) as checkout_sessions,
        count(distinct case when event_type = 'order' then session_id end) as order_sessions
    from events
    group by funnel_date, device, category, region
)

select
    funnel_date,
    device,
    category,
    region,
    view_sessions,
    add_cart_sessions,
    checkout_sessions,
    order_sessions,
    cast(add_cart_sessions as double) / nullif(view_sessions, 0) as view_to_add_cart,
    cast(checkout_sessions as double) / nullif(add_cart_sessions, 0) as add_cart_to_checkout,
    cast(order_sessions as double) / nullif(checkout_sessions, 0) as checkout_to_order
from counted
