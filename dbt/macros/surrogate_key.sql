{# Surrogate key: md5 of the listed columns joined with "|". The same columns always give the same key. #}
{% macro surrogate_key(columns) -%}
    lower(to_hex(md5(to_utf8(concat_ws('|'
    {%- for column in columns %}, cast({{ column }} as varchar){% endfor -%}
    )))))
{%- endmacro %}
