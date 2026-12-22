select
    p.product_id,
    p.name as product_name,
    p.category,
    coalesce(o.orders, 0) as orders,
    coalesce(o.units, 0) as units,
    coalesce(o.revenue, 0) as revenue,
    coalesce(v.views, 0) as views,
    round(100.0 * coalesce(o.orders, 0) / nullif(v.views, 0), 1) as view_to_order_pct,
    rank() over (order by coalesce(o.revenue, 0) desc) as revenue_rank
from {{ ref('products') }} p
left join (
    select product_id, count(*) as orders, sum(quantity) as units, round(sum(revenue), 2) as revenue
    from {{ ref('fct_orders') }} group by 1
) o using (product_id)
left join (
    select product_id, count(*) as views from {{ ref('stg_events') }}
    where event_type = 'page_view' group by 1
) v using (product_id)
order by revenue_rank
