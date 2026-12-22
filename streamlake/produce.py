"""Send generated shop events to Kafka at a steady rate (live demo)."""

import argparse
import logging
import os
import time

from .events import EventGenerator

log = logging.getLogger("streamlake.produce")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser(description="Produce shop events to Kafka")
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    p.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "shop-events"))
    p.add_argument("--rate", type=float, default=float(os.getenv("EVENTS_PER_SECOND", "20")))
    # Many shoppers, so each one visits only now and then. With a small pool at 20 events/second,
    # every shopper is active non-stop, never has a 30-minute break, and all their activity merges
    # into one endless session, which made conversion look like ~99%.
    p.add_argument("--shoppers", type=int, default=int(os.getenv("SHOPPERS", "20000")))
    a = p.parse_args()

    from kafka import KafkaProducer

    for _attempt in range(30):  # Kafka may still be starting
        try:
            producer = KafkaProducer(bootstrap_servers=a.bootstrap, acks="all", linger_ms=50)
            break
        except Exception as exc:  # noqa: BLE001
            log.info("waiting for Kafka (%s)", exc)
            time.sleep(2)
    else:
        raise SystemExit("Kafka not reachable")

    gen = EventGenerator(seed=int(time.time()), users=a.shoppers, realtime=True)
    sent = 0
    interval = 1.0 / a.rate
    for msg in gen.messages(10**12):
        producer.send(a.topic, msg.encode())
        sent += 1
        if sent % 500 == 0:
            log.info("sent %d events (%d orders, $%.2f revenue so far)", sent, gen.truth.orders, gen.truth.revenue)
        time.sleep(interval)


if __name__ == "__main__":
    main()
