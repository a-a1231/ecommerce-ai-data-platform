{# Business day (decision 1A): Silver timestamps are UTC without a zone; count days in America/New_York. #}
{% macro to_eastern_date(column) -%}
    date(at_timezone(with_timezone({{ column }}, 'UTC'), 'America/New_York'))
{%- endmacro %}
