-- Fails for every pair of versions of one customer whose validity ranges overlap.
select a.customer_id, a.customer_key as key_a, b.customer_key as key_b
from {{ ref('dim_customer') }} as a
inner join {{ ref('dim_customer') }} as b
    on a.customer_id = b.customer_id
    and a.customer_key < b.customer_key
    and a.valid_from < b.valid_to
    and b.valid_from < a.valid_to
