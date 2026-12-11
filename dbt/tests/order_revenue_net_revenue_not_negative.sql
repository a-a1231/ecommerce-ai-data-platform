-- Revenue never negative (task 4, decision 3A), error: a row = an order with net_revenue below 0.
select order_id, net_revenue
from {{ ref('order_revenue') }}
where net_revenue < 0
