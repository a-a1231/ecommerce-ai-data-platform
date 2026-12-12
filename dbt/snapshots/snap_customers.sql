{# SCD2 history of Silver customers (decision: timestamp strategy on updated_at). A new row appears
   when a customer's updated_at moves; dbt_valid_from / dbt_valid_to give each version's range. #}
{% snapshot snap_customers %}
{{
    config(
        target_schema=target.schema,
        unique_key='customer_id',
        strategy='timestamp',
        updated_at='updated_at',
        table_type='iceberg',
    )
}}
-- Grain: one row per customer per version (source: one current row per customer).
select
    customer_id,
    full_name,
    email,
    region,
    segment,
    account_status,
    created_at,
    updated_at,
    cust_flg_2,
    cust_src_cd
from {{ source('silver', 'customers') }}
where _is_valid
{% endsnapshot %}
