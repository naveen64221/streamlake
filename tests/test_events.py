import json

from streamlake.events import EventGenerator


def test_same_seed_same_stream():
    a = list(EventGenerator(seed=7).messages(500))
    b = list(EventGenerator(seed=7).messages(500))
    assert a == b


def test_stream_contains_the_mess_real_systems_have():
    gen = EventGenerator(seed=3, dup_rate=0.05, late_rate=0.05, bad_rate=0.02)
    msgs = list(gen.messages(3000))
    assert len(msgs) == 3000
    t = gen.truth
    assert t.duplicates > 0 and t.late > 0 and t.malformed > 0
    # Every message is a valid event, a duplicate, or deliberately bad.
    assert t.valid_events + t.duplicates + t.malformed == 3000
    parsed = [json.loads(m) for m in msgs if m.startswith("{") and m.endswith("}")]
    assert {"page_view", "add_to_cart", "purchase"} <= {p.get("event_type") for p in parsed}


def test_ground_truth_counts_each_order_once():
    gen = EventGenerator(seed=11, dup_rate=0.2)
    msgs = [json.loads(m) for m in gen.messages(4000) if m.endswith("}")]
    purchases = {m["order_id"] for m in msgs if m.get("event_type") == "purchase" and m.get("price", 0) >= 0
                 and m.get("event_id")}
    purchases.discard("O-bad")
    assert purchases == gen.truth.order_ids
