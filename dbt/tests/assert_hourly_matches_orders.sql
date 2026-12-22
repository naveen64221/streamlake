-- Reconciliation: hourly revenue must add up to the order-level total.
with a as (select round(sum(revenue), 2) as total from {{ ref('agg_hourly_revenue') }}),
     b as (select round(sum(revenue), 2) as total from {{ ref('fct_orders') }})
select * from a, b where abs(a.total - b.total) > 0.01
