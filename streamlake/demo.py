"""Demo scenarios: hand-made events you can push into Kafka from the dashboard,
then watch the pipeline handle them on the next run.
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta

from .events import load_products


def _event(event_type: str, user: str, product: dict, when: datetime, quantity: int = 1,
           order_id: str | None = None, event_id: str | None = None) -> dict:
    return {
        "event_id": event_id or str(uuid.uuid4()),
        "event_type": event_type,
        "event_time": when.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "user_id": user,
        "product_id": product["product_id"],
        "price": product["price"],
        "quantity": quantity,
        "order_id": order_id,
        "source": "web",
        "schema_version": 1,
    }


def _product(product_id: str) -> dict:
    return next(p for p in load_products() if p["product_id"] == product_id)


def flash_sale(product_id: str = "P001", buyers: int = 50, now: datetime | None = None) -> tuple[list[str], dict]:
    """Each buyer views, adds to cart and buys one unit. Returns (messages, expected effect)."""
    now = now or datetime.now(UTC)
    product = _product(product_id)
    messages = []
    for i in range(buyers):
        user = f"DEMO-{uuid.uuid4().hex[:8]}"
        t = now + timedelta(milliseconds=10 * i)
        messages += [json.dumps(_event("page_view", user, product, t)),
                     json.dumps(_event("add_to_cart", user, product, t + timedelta(seconds=20))),
                     json.dumps(_event("purchase", user, product, t + timedelta(seconds=40),
                                       order_id=f"O-DEMO-{uuid.uuid4().hex[:10]}"))]
    return messages, {"orders": buyers, "revenue": round(buyers * product["price"], 2), "product": product["name"]}


def duplicate_orders(product_id: str = "P004", orders: int = 20, now: datetime | None = None) -> tuple[list[str], dict]:
    """Each purchase is delivered twice (same event_id). Revenue must count it once."""
    now = now or datetime.now(UTC)
    product = _product(product_id)
    messages = []
    for i in range(orders):
        msg = json.dumps(_event("purchase", f"DEMO-{uuid.uuid4().hex[:8]}", product,
                                now + timedelta(milliseconds=10 * i), order_id=f"O-DUP-{uuid.uuid4().hex[:10]}"))
        messages += [msg, msg]  # the same event, sent twice
    return messages, {"orders": orders, "duplicates": orders, "revenue": round(orders * product["price"], 2),
                      "product": product["name"]}


def broken_events(count: int = 30) -> tuple[list[str], dict]:
    """Garbage a buggy app release might send: truncated JSON, missing fields, wrong types."""
    samples = [
        '{"event_id": "x", "event_type": "purchase", ',                      # truncated
        json.dumps({"event_type": "page_view", "price": 10}),                  # no id, user, time
        json.dumps({"event_id": "y", "event_type": "purchase", "event_time": "not-a-date", "user_id": "U1"}),
        "hello world",                                                         # not JSON at all
    ]
    messages = [samples[i % len(samples)] for i in range(count)]
    return messages, {"quarantined": count}
