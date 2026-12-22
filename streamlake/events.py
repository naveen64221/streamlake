"""Realistic e-commerce clickstream: shoppers view products, add to cart, buy.

Real event streams are messy, so the generator deliberately produces:
  - duplicates   (~1%: the same event delivered twice, as at-least-once systems do)
  - late events  (~2%: event_time minutes in the past, sent after newer events)
  - bad records  (~0.5%: broken JSON, missing fields, negative prices)

It also keeps the ground truth (orders and revenue it really generated), so the
pipeline's final numbers can be checked against it.
"""

from __future__ import annotations

import csv
import json
import random
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

EVENT_TYPES = ("page_view", "add_to_cart", "purchase")
PRODUCTS_CSV = Path(__file__).resolve().parent.parent / "dbt" / "seeds" / "products.csv"


def load_products(path: Path = PRODUCTS_CSV) -> list[dict]:
    with open(path, newline="", encoding="utf-8") as f:
        return [{**row, "price": float(row["price"])} for row in csv.DictReader(f)]


@dataclass
class GroundTruth:
    orders: int = 0
    revenue: float = 0.0
    valid_events: int = 0
    duplicates: int = 0
    malformed: int = 0
    late: int = 0
    order_ids: set = field(default_factory=set)


class EventGenerator:
    """Yields JSON strings, one per message, the way they would arrive on Kafka."""

    def __init__(self, seed: int = 42, start: datetime | None = None, users: int = 300,
                 dup_rate: float = 0.01, late_rate: float = 0.02, bad_rate: float = 0.005,
                 realtime: bool = False):
        self.rng = random.Random(seed)
        self.products = load_products()
        self.users = [f"U{n:04d}" for n in range(1, users + 1)]
        self.clock = start or datetime(2026, 12, 21, 8, 0, tzinfo=UTC)
        self.dup_rate, self.late_rate, self.bad_rate = dup_rate, late_rate, bad_rate
        self.realtime = realtime
        self.truth = GroundTruth()
        self._recent: list[str] = []

    def _uuid(self) -> str:
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def _now(self) -> datetime:
        if self.realtime:
            return datetime.now(UTC)
        self.clock += timedelta(seconds=self.rng.uniform(0.2, 6))
        return self.clock

    def _event(self, event_type: str, user: str, product: dict, when: datetime, **extra) -> dict:
        return {
            "event_id": self._uuid(),
            "event_type": event_type,
            "event_time": when.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "user_id": user,
            "product_id": product["product_id"],
            "price": product["price"],
            "quantity": extra.get("quantity", 1),
            "order_id": extra.get("order_id"),
            "source": self.rng.choice(["web", "web", "ios", "android"]),
            "schema_version": 1,
        }

    def visit(self) -> list[dict]:
        """One shopper visit: a few views, maybe a cart add, maybe a purchase."""
        user = self.rng.choice(self.users)
        events = []
        viewed = self.rng.sample(self.products, k=self.rng.randint(1, 4))
        for product in viewed:
            events.append(self._event("page_view", user, product, self._now()))
        if self.rng.random() < 0.35:
            product = self.rng.choice(viewed)
            qty = self.rng.choice([1, 1, 1, 2])
            events.append(self._event("add_to_cart", user, product, self._now(), quantity=qty))
            if self.rng.random() < 0.45:
                order_id = "O-" + self._uuid()[:13]
                events.append(self._event("purchase", user, product, self._now(), quantity=qty, order_id=order_id))
        return events

    def _record(self, event: dict) -> None:
        """Count an event in the ground truth at the moment it is actually sent."""
        self.truth.valid_events += 1
        if event["event_type"] == "purchase":
            self.truth.orders += 1
            self.truth.revenue += event["price"] * event["quantity"]
            self.truth.order_ids.add(event["order_id"])

    def _malformed(self) -> str:
        self.truth.malformed += 1
        kind = self.rng.choice(["json", "missing", "negative"])
        if kind == "json":
            return '{"event_id": "broken", "event_type": "page_view", '  # truncated message
        if kind == "missing":
            return json.dumps({"event_type": "page_view", "price": 10})  # no event_id, user, time
        bad = self._event("purchase", self.rng.choice(self.users), self.rng.choice(self.products),
                          self._now(), order_id="O-bad")
        bad["price"] = -5.0
        return json.dumps(bad)

    def messages(self, count: int):
        """Yield `count` raw messages (strings)."""
        produced = 0
        pending_late: list[dict] = []
        while produced < count:
            for event in self.visit():
                if produced >= count:
                    break
                if self.rng.random() < self.late_rate:
                    pending_late.append(event)  # sent later with its original, older timestamp
                    continue
                msg = json.dumps(event)
                yield msg
                produced += 1
                self._record(event)
                if self.rng.random() < self.dup_rate and produced < count:
                    yield msg  # redelivery: same event_id
                    produced += 1
                    self.truth.duplicates += 1
                if self.rng.random() < self.bad_rate and produced < count:
                    yield self._malformed()
                    produced += 1
                if pending_late and self.rng.random() < 0.3 and produced < count:
                    late = pending_late.pop(0)
                    yield json.dumps(late)
                    produced += 1
                    self._record(late)
                    self.truth.late += 1
        self.truth.revenue = round(self.truth.revenue, 2)
