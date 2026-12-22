select
    date_trunc('hour', ordered_at) as hour,
    count(*) as orders,
    sum(quantity) as units,
    round(sum(revenue), 2) as revenue,
    round(avg(revenue), 2) as avg_order_value
from {{ ref('fct_orders') }}
group by 1
order by 1
