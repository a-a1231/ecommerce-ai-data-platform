{#- Blue-green Gold. Every Gold model is built into <gold database>_<colour> (var gold_colour:
    blue or green), the one that is not live. The views in <gold database> are repointed to the new
    colour by switch_gold_views, only after the whole build and all its tests passed
    (dbt/gold_build.sh). The snapshot and the data quality tables stay in <gold database>. -#}

{% macro fixed_gold_models() -%}
    {{ return(var('gold_fixed_models', ['dq_history', 'dq_daily'])) }}
{%- endmacro %}

{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if node.resource_type == 'model' and node.name not in fixed_gold_models() -%}
        {{ target.schema }}_{{ var('gold_colour') }}
    {%- else -%}
        {{ target.schema }}
    {%- endif -%}
{%- endmacro %}

{#- dbt run-operation switch_gold_views --args '{colour: green}'. A table of the old layout (the
    first switch) is dropped before its view is created. -#}
{% macro switch_gold_views(colour) -%}
    {%- if execute -%}
        {%- set live = target.schema -%}
        {%- set built = live ~ '_' ~ colour -%}
        {%- for node in graph.nodes.values() if node.resource_type == 'model'
                and node.name not in fixed_gold_models() -%}
            {%- set existing = adapter.get_relation(database=target.database, schema=live,
                                                    identifier=node.name) -%}
            {%- if existing is not none and existing.type == 'table' -%}
                {%- do run_query('drop table if exists `' ~ live ~ '`.`' ~ node.name ~ '`') -%}
            {%- endif -%}
            {#- views use double quotes: Athena rejects backticks in view DDL -#}
            {%- do run_query('create or replace view "' ~ live ~ '"."' ~ node.name
                             ~ '" as select * from "' ~ built ~ '"."' ~ node.name ~ '"') -%}
            {{ log('view ' ~ live ~ '.' ~ node.name ~ ' -> ' ~ built, info=True) }}
        {%- endfor -%}
    {%- endif -%}
{%- endmacro %}
