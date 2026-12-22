import json

import pyarrow.parquet as pq

from streamlake.ingest import BronzeWriter, Message, ingest_messages, parse


def event(i, ts="2026-12-21T09:15:00.000Z"):
    return json.dumps({"event_id": f"e{i}", "event_type": "page_view", "event_time": ts, "user_id": "U1",
                       "product_id": "P001", "price": 9.5, "quantity": 1})


def test_parse_accepts_good_and_explains_bad():
    rec, err = parse(Message(event(1), partition=2, offset=40))
    assert err is None and rec["event_id"] == "e1" and rec["kafka_offset"] == 40 and rec["price"] == "9.5"
    assert parse(Message('{"event_id": '))[1].startswith("invalid json")
    assert parse(Message('[1, 2]'))[1] == "not a json object"
    assert "missing fields" in parse(Message(json.dumps({"event_type": "x"})))[1]
    bad_time = json.loads(event(2))
    bad_time["event_time"] = "yesterday"
    assert parse(Message(json.dumps(bad_time)))[1] == "bad event_time"


def test_partitions_by_event_hour_and_quarantines(tmp_path):
    msgs = [event(1, "2026-12-21T09:15:00Z"), event(2, "2026-12-21T10:01:00Z"), "not json",
            event(3, "2026-12-21T09:59:59Z")]
    stats = ingest_messages(msgs, tmp_path)
    assert stats == {"written": 3, "quarantined": 1, "files": 3}
    h09 = pq.read_table(tmp_path / "bronze/events/dt=2026-12-21/hour=09")
    h10 = pq.read_table(tmp_path / "bronze/events/dt=2026-12-21/hour=10")
    assert sorted(h09.column("event_id").to_pylist()) == ["e1", "e3"]
    assert h10.column("event_id").to_pylist() == ["e2"]
    q = pq.read_table(next((tmp_path / "quarantine").rglob("*.parquet")))
    assert q.column("raw").to_pylist() == ["not json"]


def test_no_partial_files_left_behind(tmp_path):
    ingest_messages([event(i) for i in range(50)], tmp_path, max_records=10)
    assert not list(tmp_path.rglob("*.tmp"))
    assert len(list(tmp_path.rglob("*.parquet"))) == 5


def test_flush_triggers_on_size():
    w = BronzeWriter("unused", max_records=3, max_seconds=1e9)
    for i in range(2):
        w.add(Message(event(i)))
    assert not w.should_flush()
    w.add(Message(event(3)))
    assert w.should_flush()
