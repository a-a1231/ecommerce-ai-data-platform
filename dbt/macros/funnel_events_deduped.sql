{#- The one shared step of the batch funnel: a macro, not a model, because every dbt/models/*.sql is a
    Gold table (blue-green views, metadata refresh and the catalog all assume that). Inlined as a
    subquery into the two funnel models.
    Grain: one row per event_id. Kafka can deliver an event twice; the copy with the lowest
    (_kafka_partition, _kafka_offset) is kept. funnel_date is event_time (a UTC wall-clock timestamp
    in Bronze) as the America/New_York date. The same rule is in sql/reports/nightly_funnel.sql. -#}
{% macro funnel_events_deduped() -%}
(
    select
        event_id,
        event_type,
        session_id,
        event_time,
        date(at_timezone(with_timezone(event_time, 'UTC'), 'America/New_York')) as funnel_date,
        device,
        category,
        region
    from (
        select
            event_id, event_type, session_id, event_time, device, category, region,
            row_number() over (
                partition by event_id order by _kafka_partition, _kafka_offset
            ) as keep
        from {{ source('bronze', 'funnel_events') }}
    )
    where keep = 1
)
{%- endmacro %}
