"""StreamLake dashboard: reads the gold Parquet tables and the last pipeline run's metrics.

  streamlit run dashboard/app.py
"""

import json
import os
from pathlib import Path

import duckdb
import streamlit as st

LAKE = Path(os.getenv("LAKE_DIR", "lake"))
GOLD = LAKE / "gold"

st.set_page_config(page_title="StreamLake", page_icon="🌊", layout="wide")
st.title("🌊 StreamLake: live shop analytics")
st.caption("Kafka → bronze (Parquet) → Spark silver → dbt gold → this page. Refreshes every 15 seconds.")


def query(sql: str):
    """Fresh in-memory DuckDB per query: gold files are plain Parquet, so no database locks."""
    con = duckdb.connect()
    try:
        return con.sql(sql).df()
    finally:
        con.close()


def kpi(col, label: str, value: str) -> None:
    """A number card drawn with plain HTML.

    Streamlit's st.metric loads a separate script named Metric.*.js, which some ad and privacy
    blockers refuse to download, so the cards would show an error instead of the number.
    """
    col.markdown(
        f"<div style='padding:4px 0'><div style='font-size:0.9rem;opacity:0.7'>{label}</div>"
        f"<div style='font-size:2rem;font-weight:600;line-height:1.3'>{value}</div></div>",
        unsafe_allow_html=True,
    )


def gold(name: str) -> str:
    return f"read_parquet('{(GOLD / f'{name}.parquet').as_posix()}')"


@st.fragment(run_every=15)
def body():
    if not (GOLD / "fct_orders.parquet").exists():
        st.info("No gold data yet. The pipeline runs every 5 minutes (or run `python -m streamlake.run_local`).")
        return
    try:
        totals = query(f"select count(*) as orders, coalesce(sum(revenue), 0) as revenue, "
                       f"coalesce(avg(revenue), 0) as aov from {gold('fct_orders')}").iloc[0]
        funnel = query(f"select * from {gold('agg_funnel_daily')} order by day")
        hourly = query(f"select hour, revenue, orders from {gold('agg_hourly_revenue')} order by hour")
        top = query(f"select product_name, category, orders, revenue, views, view_to_order_pct "
                    f"from {gold('agg_top_products')} order by revenue_rank limit 10")
        by_source = query(f"select source, count(*) as orders, round(sum(revenue), 2) as revenue "
                          f"from {gold('fct_orders')} group by 1 order by 3 desc")
    except duckdb.Error as exc:  # the pipeline may be rewriting a file right now
        st.warning(f"Gold tables are being refreshed, retrying shortly ({exc.__class__.__name__}).")
        return

    sessions = int(funnel["sessions"].sum()) if len(funnel) else 0
    purchased = int(funnel["purchased"].sum()) if len(funnel) else 0
    c1, c2, c3, c4 = st.columns(4)
    kpi(c1, "Revenue", f"${totals.revenue:,.2f}")
    kpi(c2, "Orders", f"{int(totals.orders):,}")
    kpi(c3, "Avg order value", f"${totals.aov:,.2f}")
    kpi(c4, "Conversion (sessions that bought)", f"{100 * purchased / sessions:.1f}%" if sessions else "n/a")

    left, right = st.columns([3, 2])
    with left:
        st.subheader("Revenue per hour")
        st.bar_chart(hourly, x="hour", y="revenue", height=280)
    with right:
        st.subheader("Funnel")
        if len(funnel):
            carted = int(funnel["added_to_cart"].sum())
            st.bar_chart({"stage": ["1 · sessions", "2 · added to cart", "3 · purchased"],
                          "sessions": [sessions, carted, purchased]},
                         x="stage", y="sessions", height=280)
            st.caption(f"{100 * carted / sessions:.1f}% of sessions add to cart; "
                       f"{100 * purchased / max(carted, 1):.1f}% of those buy")

    left, right = st.columns([3, 2])
    with left:
        st.subheader("Top products")
        st.dataframe(top, hide_index=True, use_container_width=True,
                     column_config={"revenue": st.column_config.NumberColumn(format="$%.2f"),
                                    "view_to_order_pct": st.column_config.NumberColumn("view→order %")})
    with right:
        st.subheader("Orders by channel")
        st.dataframe(by_source, hide_index=True, use_container_width=True)

    metrics_file = LAKE / "metrics" / "last_run.json"
    if metrics_file.exists():
        m = json.loads(metrics_file.read_text())
        st.subheader("Data quality (last pipeline run)")
        q1, q2, q3, q4, q5 = st.columns(5)
        kpi(q1, "Raw events", f"{m['bronze_rows']:,}")
        kpi(q2, "Clean events", f"{m['silver_events']:,}")
        kpi(q3, "Duplicates removed", f"{m['duplicates_removed']:,}")
        kpi(q4, "Rejected (rule breakers)", f"{m['rejected']:,}")
        kpi(q5, "Quarantined (unreadable)", f"{m['quarantined']:,}")
        st.caption(f"Last run: {m['run_at']} · {m['sessions']:,} sessions")


body()


# ---- Demo control panel -------------------------------------------------------------------
# Pushes hand-made events into Kafka. They flow through the real pipeline: ingester -> bronze,
# then on the next Airflow run Spark -> quality gate -> dbt -> this page.

@st.cache_resource
def kafka_producer():
    from kafka import KafkaProducer

    return KafkaProducer(bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"), acks="all")


def send(messages: list[str]) -> None:
    producer = kafka_producer()
    for m in messages:
        producer.send(os.getenv("KAFKA_TOPIC", "shop-events"), m.encode())
    producer.flush()


st.divider()
st.subheader("🎮 Demo control panel")
st.caption("Send real events into Kafka, then run the pipeline in Airflow (▶ Trigger) or wait for the next "
           "5-minute run, and watch the numbers above change.")

from streamlake import demo  # noqa: E402

products = {p["name"]: p["product_id"] for p in demo.load_products()}
c1, c2, c3 = st.columns(3)
with c1:
    name = st.selectbox("Product", list(products), index=0)
    buyers = st.number_input("Buyers", min_value=1, max_value=500, value=50, step=10)
    if st.button("🛒 Run a flash sale", use_container_width=True):
        msgs, expect = demo.flash_sale(products[name], int(buyers))
        try:
            send(msgs)
            st.success(f"Sent {len(msgs)} events. Expect Orders +{expect['orders']} and "
                       f"Revenue +${expect['revenue']:,.2f} ({expect['product']}) after the next run.")
        except Exception as exc:  # noqa: BLE001
            st.error(f"Kafka not reachable: {exc}")
with c2:
    dups = st.number_input("Orders sent twice", min_value=1, max_value=200, value=20, step=5)
    if st.button("🔁 Send duplicate orders", use_container_width=True):
        msgs, expect = demo.duplicate_orders(orders=int(dups))
        try:
            send(msgs)
            n = expect["orders"]
            st.success(f"Sent {len(msgs)} events ({n} orders, each twice). Expect Orders +{n} "
                       f"(not {2 * n}) and Duplicates removed +{expect['duplicates']}.")
        except Exception as exc:  # noqa: BLE001
            st.error(f"Kafka not reachable: {exc}")
with c3:
    bad = st.number_input("Broken events", min_value=1, max_value=500, value=30, step=10)
    if st.button("💥 Send broken events", use_container_width=True):
        msgs, expect = demo.broken_events(int(bad))
        try:
            send(msgs)
            st.success(f"Sent {len(msgs)} broken events. Expect Quarantined +{expect['quarantined']}; "
                       "revenue and orders unchanged.")
        except Exception as exc:  # noqa: BLE001
            st.error(f"Kafka not reachable: {exc}")
st.markdown("[Open the pipeline in Airflow ↗](http://localhost:8080/dags/streamlake_pipeline)")
