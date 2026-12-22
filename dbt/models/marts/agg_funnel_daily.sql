-- Conversion funnel per day: how many sessions viewed, carted, bought.
select
    session_date as day,
    count(*) as sessions,
    count(*) filter (where page_views > 0) as viewed,
    count(*) filter (where added_to_cart) as added_to_cart,
    count(*) filter (where purchased) as purchased,
    round(100.0 * count(*) filter (where added_to_cart) / nullif(count(*), 0), 1) as cart_rate_pct,
    round(100.0 * count(*) filter (where purchased) / nullif(count(*) filter (where added_to_cart), 0), 1) as checkout_rate_pct,
    round(100.0 * count(*) filter (where purchased) / nullif(count(*), 0), 1) as conversion_pct
from {{ ref('stg_sessions') }}
group by 1
order by 1
