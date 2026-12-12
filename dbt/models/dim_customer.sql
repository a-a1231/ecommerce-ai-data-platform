-- Grain: one row per customer per version (SCD2 from snap_customers).
-- customer_key is the surrogate key of one version. The first version of a customer is valid from the
-- start of time (1970), so an order placed before the snapshot saw the customer still finds a key;
-- the current version is valid to 9999-12-31. Pick the version valid at a time t with
-- valid_from <= t and t < valid_to.
-- No PII here (decision P1A): name and email stay in Silver customers and the snapshot only.
-- The row with customer_key 'unknown' is the unknown member: facts point at it when the customer is
-- blank or not in Silver, so no fact key is null (decision P2A).
with versions as (
    -- grain: one row per customer version
    select
        *,
        row_number() over (partition by customer_id order by dbt_valid_from) as version_number
    from {{ ref('snap_customers') }}
)

select * from (
select
    {{ surrogate_key(['customer_id', 'dbt_valid_from']) }} as customer_key,
    customer_id,
    region,
    segment,
    account_status,
    cust_src_cd as acquisition_channel,
    coalesce(cust_flg_2 = 1, false) as is_marketing_opt_in,
    created_at as signup_ts,
    case when version_number = 1 then {{ valid_from_start() }} else dbt_valid_from end as valid_from,
    coalesce(dbt_valid_to, {{ valid_to_end() }}) as valid_to,
    dbt_valid_to is null as is_current
from versions

union all

select
    'unknown' as customer_key,
    'unknown' as customer_id,
    'unknown' as region,
    'unknown' as segment,
    'unknown' as account_status,
    'unknown' as acquisition_channel,
    false as is_marketing_opt_in,
    cast(null as timestamp(6) with time zone) as signup_ts,
    {{ valid_from_start() }} as valid_from,
    {{ valid_to_end() }} as valid_to,
    true as is_current
)
