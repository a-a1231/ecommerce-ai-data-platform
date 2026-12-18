-- Old nightly funnel report (batch, Athena only): distinct sessions per stage and the 3 conversions
-- per device, for ONE America/New_York day, straight on the Bronze funnel events.
-- Placeholders (filled by scripts/nightly_funnel.py, both checked): {database} = edp_<stage>_bronze,
-- {day} = the New York day, YYYY-MM-DD.
-- Same rules as dbt/macros/funnel_events_deduped.sql (Gold): duplicates (same event_id, redelivered by
-- Kafka) keep the lowest (_kafka_partition, _kafka_offset); funnel_date = event_time (UTC) as the
-- New York date. The event_time bounds only prune partitions (Bronze is partitioned by UTC day):
-- a New York day lies inside [day - 1 day, day + 2 days) UTC, and every copy of an event has the same time.
with deduped as (
    select
        event_id, event_type, session_id, device,
        date(at_timezone(with_timezone(event_time, 'UTC'), 'America/New_York')) as funnel_date
    from (
        select
            event_id, event_type, session_id, device, event_time,
            row_number() over (
                partition by event_id order by _kafka_partition, _kafka_offset
            ) as keep
        from {database}.funnel_events
        where event_time >= timestamp '{day} 00:00:00' - interval '1' day
          and event_time <  timestamp '{day} 00:00:00' + interval '2' day
    )
    where keep = 1
),

counted as (
    select
        funnel_date,
        device,
        count(distinct case when event_type = 'view' then session_id end) as view_sessions,
        count(distinct case when event_type = 'add_cart' then session_id end) as add_cart_sessions,
        count(distinct case when event_type = 'checkout' then session_id end) as checkout_sessions,
        count(distinct case when event_type = 'order' then session_id end) as order_sessions
    from deduped
    where funnel_date = date '{day}'
    group by funnel_date, device
)

select
    funnel_date,
    device,
    view_sessions,
    add_cart_sessions,
    checkout_sessions,
    order_sessions,
    cast(add_cart_sessions as double) / nullif(view_sessions, 0) as view_to_add_cart,
    cast(checkout_sessions as double) / nullif(add_cart_sessions, 0) as add_cart_to_checkout,
    cast(order_sessions as double) / nullif(checkout_sessions, 0) as checkout_to_order
from counted
order by device
