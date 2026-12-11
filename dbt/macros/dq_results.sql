{#- Gold data quality results. Same columns as silver_dq.DQ_DDL (glue/silver_dq.py), written by
    dbt hooks (dbt_project.yml). Only when execute is true, so parse and compile do nothing.
    run_ts is a plain timestamp in UTC: Athena DDL cannot declare one with a time zone. -#}

{% macro create_gold_dq_results() -%}
    {%- if execute -%}
create table if not exists `{{ target.schema }}`.`_dq_results` (
    run_ts timestamp, stage string, layer string, source string, `table` string,
    batch_id string, rule string, level string, outcome string, detail string
)
location '{{ target.s3_data_dir }}{{ target.schema }}/_dq_results/'
tblproperties ('table_type' = 'ICEBERG', 'format' = 'parquet')
    {%- endif -%}
{%- endmacro %}

{#- One row per test result of this run. A generic test's table is the model or source it is
    declared on (its "model" argument); a singular test's is the first one it refers to. -#}
{% macro record_gold_dq_results(results) -%}
    {%- if execute -%}
        {%- set rows = [] -%}
        {%- for result in results if result.node.resource_type == 'test' -%}
            {%- set node = result.node -%}
            {%- if node.test_metadata -%}
                {%- set tested = node.test_metadata.kwargs['model'].split("'")[-2] -%}
            {%- else -%}
                {%- set tested = node.depends_on.nodes[0].split('.')[-1] -%}
            {%- endif -%}
            {%- set level = 'warning' if node.config.severity | lower == 'warn' else 'critical' -%}
            {%- set outcome = 'Passed' if result.status == 'pass' else 'Failed' -%}
            {%- if result.failures is not none -%}
                {%- set detail = 'failures: ' ~ result.failures -%}
            {%- else -%}
                {%- set detail = (result.message or result.status) | string -%}
            {%- endif -%}
            {%- do rows.append(
                "(timestamp '" ~ run_started_at.strftime('%Y-%m-%d %H:%M:%S') ~ "', '"
                ~ target.name ~ "', 'gold', 'dbt', '" ~ tested ~ "', '" ~ invocation_id ~ "', '"
                ~ node.name ~ "', '" ~ level ~ "', '" ~ outcome ~ "', '"
                ~ detail[:1000].replace("'", "''") ~ "')"
            ) -%}
        {%- endfor -%}
        {%- if rows -%}
insert into "{{ target.schema }}"."_dq_results"
    (run_ts, stage, layer, source, "table", batch_id, rule, level, outcome, detail)
values
{{ rows | join(',\n') }}
        {%- endif -%}
    {%- endif -%}
{%- endmacro %}
