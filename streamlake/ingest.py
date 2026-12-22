"""Kafka -> bronze layer of the data lake.

Messages are buffered and written as Parquet files partitioned by event date and
hour (bronze/events/dt=YYYY-MM-DD/hour=HH/). Records that cannot be parsed or
miss required fields go to a quarantine folder instead of being dropped silently.

Delivery is at-least-once: Kafka offsets are committed only after the file is
safely on disk. A crash between the two can write a batch twice; the Spark job
removes duplicates by event_id, so the end result is still exactly-once.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

log = logging.getLogger("streamlake.ingest")

REQUIRED = ("event_id", "event_type", "event_time", "user_id")
BRONZE_COLUMNS = ("event_id", "event_type", "event_time", "user_id", "product_id", "price",
                  "quantity", "order_id", "source", "schema_version",
                  "kafka_partition", "kafka_offset", "ingested_at")


@dataclass
class Message:
    value: bytes | str
    partition: int = 0
    offset: int = 0


def parse(message: Message) -> tuple[dict | None, str | None]:
    """Return (record, None) or (None, reason). Bronze keeps values as text: typing is Spark's job."""
    raw = message.value.decode("utf-8", "replace") if isinstance(message.value, bytes) else message.value
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        return None, f"invalid json: {exc.msg}"
    if not isinstance(data, dict):
        return None, "not a json object"
    missing = [k for k in REQUIRED if not data.get(k)]
    if missing:
        return None, "missing fields: " + ",".join(missing)
    try:
        datetime.fromisoformat(str(data["event_time"]).replace("Z", "+00:00"))
    except ValueError:
        return None, "bad event_time"
    record = {k: (None if data.get(k) is None else str(data.get(k))) for k in BRONZE_COLUMNS[:10]}
    record["kafka_partition"] = message.partition
    record["kafka_offset"] = message.offset
    return record, None


class BronzeWriter:
    def __init__(self, lake: str | Path, max_records: int = 500, max_seconds: float = 10.0):
        self.lake = Path(lake)
        self.max_records, self.max_seconds = max_records, max_seconds
        self.buffer: list[dict] = []
        self.quarantine: list[dict] = []
        self.started = time.monotonic()
        self.stats = {"written": 0, "quarantined": 0, "files": 0}

    def add(self, message: Message) -> None:
        record, reason = parse(message)
        now = datetime.now(UTC).isoformat(timespec="milliseconds")
        if record is None:
            raw = message.value.decode("utf-8", "replace") if isinstance(message.value, bytes) else message.value
            self.quarantine.append({"raw": raw[:2000], "reason": reason, "kafka_partition": message.partition,
                                    "kafka_offset": message.offset, "received_at": now})
        else:
            record["ingested_at"] = now
            self.buffer.append(record)

    def should_flush(self) -> bool:
        pending = len(self.buffer) + len(self.quarantine)
        return pending >= self.max_records or (pending and time.monotonic() - self.started >= self.max_seconds)

    def flush(self) -> int:
        """Write buffered records; return how many messages were persisted."""
        count = len(self.buffer) + len(self.quarantine)
        groups: dict[tuple[str, str], list[dict]] = {}
        for r in self.buffer:
            ts = datetime.fromisoformat(r["event_time"].replace("Z", "+00:00")).astimezone(UTC)
            groups.setdefault((ts.strftime("%Y-%m-%d"), ts.strftime("%H")), []).append(r)
        for (dt, hour), rows in groups.items():
            table = pa.table({c: [r.get(c) for r in rows] for c in BRONZE_COLUMNS},
                             schema=pa.schema([(c, pa.int64() if c.startswith("kafka_") else pa.string())
                                               for c in BRONZE_COLUMNS]))
            self._write(self.lake / "bronze" / "events" / f"dt={dt}" / f"hour={hour}", table)
        if self.quarantine:
            day = datetime.now(UTC).strftime("%Y-%m-%d")
            self._write(self.lake / "quarantine" / f"dt={day}", pa.Table.from_pylist(self.quarantine))
        self.stats["written"] += len(self.buffer)
        self.stats["quarantined"] += len(self.quarantine)
        self.buffer, self.quarantine = [], []
        self.started = time.monotonic()
        return count

    def _write(self, folder: Path, table: pa.Table) -> None:
        folder.mkdir(parents=True, exist_ok=True)
        final = folder / f"part-{uuid.uuid4().hex[:12]}.parquet"
        tmp = final.with_suffix(".parquet.tmp")
        pq.write_table(table, tmp, compression="zstd")
        os.replace(tmp, final)  # readers never see a half-written file
        self.stats["files"] += 1


def ingest_messages(messages, lake: str | Path, max_records: int = 500) -> dict:
    """Write an iterable of raw messages (no Kafka): used by tests and the local demo."""
    writer = BronzeWriter(lake, max_records=max_records, max_seconds=1e9)
    for offset, value in enumerate(messages):
        writer.add(Message(value=value, offset=offset))
        if writer.should_flush():
            writer.flush()
    writer.flush()
    return writer.stats


def run_kafka(bootstrap: str, topic: str, lake: str, group: str) -> None:
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(topic, bootstrap_servers=bootstrap, group_id=group,
                             enable_auto_commit=False, auto_offset_reset="earliest")
    writer = BronzeWriter(lake)
    log.info("consuming %s from %s into %s", topic, bootstrap, lake)
    while True:
        batch = consumer.poll(timeout_ms=1000, max_records=500)
        for records in batch.values():
            for r in records:
                writer.add(Message(value=r.value, partition=r.partition, offset=r.offset))
        if writer.should_flush():
            n = writer.flush()
            consumer.commit()  # only after the data is on disk
            log.info("flushed %d messages (total %s)", n, writer.stats)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser(description="Kafka -> bronze Parquet")
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    p.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "shop-events"))
    p.add_argument("--lake", default=os.getenv("LAKE_DIR", "lake"))
    p.add_argument("--group", default="streamlake-bronze")
    a = p.parse_args()
    run_kafka(a.bootstrap, a.topic, a.lake, a.group)


if __name__ == "__main__":
    main()
