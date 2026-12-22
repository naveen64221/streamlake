-- A funnel can only narrow: purchased <= added_to_cart <= sessions on every day.
select * from {{ ref('agg_funnel_daily') }}
where purchased > added_to_cart or added_to_cart > sessions
