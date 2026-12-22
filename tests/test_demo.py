"""The demo buttons' events go through the real ingest + Spark path and have exactly the promised effect."""

import json

from streamlake import demo, spark_silver
from streamlake.ingest import ingest_messages


def test_flash_sale_events_are_complete_journeys():
    msgs, expect = demo.flash_sale("P001", buyers=5)
    events = [json.loads(m) for m in msgs]
    assert [e["event_type"] for e in events[:3]] == ["page_view", "add_to_cart", "purchase"]
    assert sum(e["event_type"] == "purchase" for e in events) == 5
    assert expect == {"orders": 5, "revenue": 2499.95, "product": "Flash Phone X"}


def test_demo_scenarios_through_the_pipeline(tmp_path, spark):
    sale, sale_expect = demo.flash_sale("P002", buyers=10)
    dups, dup_expect = demo.duplicate_orders("P004", orders=7)
    broken, broken_expect = demo.broken_events(9)
    stats = ingest_messages(sale + dups + broken, tmp_path)
    assert stats["quarantined"] == broken_expect["quarantined"]

    metrics = spark_silver.run(tmp_path, spark=spark)
    assert metrics["duplicates_removed"] == dup_expect["duplicates"]
    purchases = (spark.read.parquet(str(tmp_path / "silver/events"))
                 .filter("event_type = 'purchase'").collect())
    assert len(purchases) == sale_expect["orders"] + dup_expect["orders"]
    revenue = round(sum(r.price * r.quantity for r in purchases), 2)
    assert revenue == round(sale_expect["revenue"] + dup_expect["revenue"], 2)
