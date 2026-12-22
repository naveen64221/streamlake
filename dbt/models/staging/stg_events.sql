-- Clean, deduplicated events produced by the Spark job.
select
    event_id,
    event_type,
    event_ts,
    user_id,
    session_id,
    product_id,
    price,
    quantity,
    order_id,
    source,
    cast(dt as date) as event_date
from read_parquet('{{ var("lake") }}/silver/events/**/*.parquet', hive_partitioning = true)
