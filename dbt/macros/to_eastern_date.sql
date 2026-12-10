{# Business day (decision 1A): Silver timestamps are Iceberg timestamps with time zone (UTC); count days in America/New_York. #}
{% macro to_eastern_date(column) -%}
    date(at_timezone({{ column }}, 'America/New_York'))
{%- endmacro %}
