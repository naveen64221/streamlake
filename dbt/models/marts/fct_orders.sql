-- One row per order.
select
    e.order_id,
    e.event_ts as ordered_at,
    e.event_date as order_date,
    e.user_id,
    e.session_id,
    e.product_id,
    p.name as product_name,
    p.category,
    e.quantity,
    e.price,
    round(e.price * e.quantity, 2) as revenue,
    e.source
from {{ ref('stg_events') }} e
left join {{ ref('products') }} p using (product_id)
where e.event_type = 'purchase'
