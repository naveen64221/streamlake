import json

from streamlake import spark_silver
from streamlake.ingest import ingest_messages


def ev(eid, ts, user="U1", etype="page_view", price=10.0, qty=1, order=None):
    return json.dumps({"event_id": eid, "event_type": etype, "event_time": ts, "user_id": user,
                       "product_id": "P001", "price": price, "quantity": qty, "order_id": order})


def test_dedupe_reject_and_sessionize(tmp_path, spark):
    msgs = [
        ev("a", "2026-12-21T09:00:00Z"),
        ev("a", "2026-12-21T09:00:00Z"),                       # redelivered duplicate
        ev("b", "2026-12-21T09:10:00Z", etype="add_to_cart"),
        ev("c", "2026-12-21T09:20:00Z", etype="purchase", order="O1"),
        ev("d", "2026-12-21T10:30:00Z"),                       # 70 min gap -> new session
        ev("e", "2026-12-21T09:05:00Z", user="U2"),
        ev("f", "2026-12-21T09:06:00Z", user="U2", price=-1),  # rejected: negative price
        ev("g", "2026-12-21T09:07:00Z", user="U2", etype="purchase"),  # rejected: no order_id
    ]
    ingest_messages(msgs, tmp_path)
    m = spark_silver.run(tmp_path, spark=spark)
    assert m["bronze_rows"] == 8 and m["rejected"] == 2 and m["duplicates_removed"] == 1 and m["silver_events"] == 5

    events = {r.event_id: r for r in spark.read.parquet(str(tmp_path / "silver/events")).collect()}
    assert set(events) == {"a", "b", "c", "d", "e"}
    assert events["a"].session_id == events["b"].session_id == events["c"].session_id
    assert events["d"].session_id != events["a"].session_id
    assert events["e"].session_id.startswith("U2-")

    sessions = {r.session_id: r for r in spark.read.parquet(str(tmp_path / "silver/sessions")).collect()}
    first = sessions[events["a"].session_id]
    assert (first.events, first.page_views, first.added_to_cart, first.purchased, first.revenue) == (3, 1, 1, 1, 10.0)
    reasons = sorted(r.reject_reason for r in spark.read.parquet(str(tmp_path / "silver/rejects")).collect())
    assert reasons == ["invalid price", "purchase without order_id"]


def test_rerun_is_idempotent(tmp_path, spark):
    ingest_messages([ev(f"x{i}", f"2026-12-21T09:{i:02d}:00Z") for i in range(30)], tmp_path)
    first = spark_silver.run(tmp_path, spark=spark)
    second = spark_silver.run(tmp_path, spark=spark)
    assert first["silver_events"] == second["silver_events"] == 30
    assert spark.read.parquet(str(tmp_path / "silver/events")).count() == 30
