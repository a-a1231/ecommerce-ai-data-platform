{# Open ends of a dimension's validity range (Silver and snapshot timestamps carry UTC). #}
{% macro valid_from_start() -%}from_iso8601_timestamp('1970-01-01T00:00:00Z'){%- endmacro %}
{% macro valid_to_end() -%}from_iso8601_timestamp('9999-12-31T00:00:00Z'){%- endmacro %}
