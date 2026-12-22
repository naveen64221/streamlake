select
    session_id,
    user_id,
    session_start,
    session_end,
    events,
    page_views,
    added_to_cart = 1 as added_to_cart,
    purchased = 1 as purchased,
    revenue,
    duration_seconds,
    cast(dt as date) as session_date
from read_parquet('{{ var("lake") }}/silver/sessions/**/*.parquet', hive_partitioning = true)
