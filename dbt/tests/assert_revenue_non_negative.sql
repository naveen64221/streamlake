-- Fails if any order has negative revenue (Spark should have rejected those).
select * from {{ ref('fct_orders') }} where revenue < 0
