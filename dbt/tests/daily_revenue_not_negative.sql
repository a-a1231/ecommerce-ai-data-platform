-- Revenue never negative (task 4, decision 3A), error: a row = a day with revenue below 0.
select order_day, revenue
from {{ ref('daily_revenue') }}
where revenue < 0
