-- Grain: one row per payment (Silver payments.payment_id).
select
    payment_id,
    order_id,
    pmt_mthd_cd as payment_method_code,
    payment_status,
    amount as payment_amount,
    coalesce(refund_amount, 0) as refund_amount,
    payment_ts,
    {{ to_eastern_date('payment_ts') }} as payment_date,
    payment_status = 'failed' as is_failed,
    pmt_rsp_cd as response_code
from {{ source('silver', 'payments') }}
where _is_valid
