"""Publish clickstream and order-status events to Kafka.

    commerce-job produce_events --env dev --rate 25 --duration 600

* clickstream.events : page views / searches / add-to-cart, keyed by customer_id
* order.events       : order status changes (PAID, SHIPPED, ...), keyed by order_id

Deliberate imperfections the streaming job must handle:
  * late events (eventTime up to 8 minutes in the past) -> watermarks
  * duplicate deliveries of the same eventId           -> dedup
  * out-of-order status events for one order           -> "newest event wins" MERGE
"""
from __future__ import annotations

import argparse
import json
import random
import signal
import time
import uuid
from datetime import datetime, timedelta, timezone

from commerce_platform.config import load_config
from commerce_platform.log import get_logger

EVENT_TYPES = ["page_view", "page_view", "page_view", "search", "add_to_cart"]
PAGES = ["/", "/search", "/product", "/product/detail", "/cart", "/checkout"]
STATUSES = ["PAID", "SHIPPED", "DELIVERED", "CANCELLED"]


def iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def click_event(customer_id: int, now: datetime, rng: random.Random, late_ratio: float) -> dict:
    ts = now - timedelta(minutes=rng.uniform(1, 8)) if rng.random() < late_ratio else now
    return {"eventId": str(uuid.UUID(int=rng.getrandbits(128))), "customerId": customer_id,
            "eventType": rng.choice(EVENT_TYPES), "page": rng.choice(PAGES), "eventTime": iso(ts)}


def order_event(order_id: int, now: datetime, rng: random.Random) -> dict:
    return {"eventId": str(uuid.UUID(int=rng.getrandbits(128))), "orderId": order_id,
            "status": rng.choice(STATUSES), "eventTime": iso(now - timedelta(seconds=rng.uniform(0, 120)))}


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--env", default=None)
    p.add_argument("--rate", type=float, default=25, help="click events per second")
    p.add_argument("--customers", type=int, default=2000)
    p.add_argument("--max-order-id", type=int, default=20000)
    p.add_argument("--order-event-ratio", type=float, default=0.2)
    p.add_argument("--late-ratio", type=float, default=0.05)
    p.add_argument("--dup-ratio", type=float, default=0.02)
    p.add_argument("--duration", type=int, default=0, help="seconds; 0 = until Ctrl+C")
    args = p.parse_args(argv)

    from confluent_kafka import Producer

    cfg = load_config(args.env)
    log = get_logger("commerce.produce_events", env=cfg.env, job="produce_events")
    producer = Producer({"bootstrap.servers": cfg.kafka.bootstrap, "enable.idempotence": True,
                         "acks": "all", "linger.ms": 20})
    rng = random.Random()
    running = {"on": True}
    signal.signal(signal.SIGINT, lambda *_: running.update(on=False))
    signal.signal(signal.SIGTERM, lambda *_: running.update(on=False))

    def send(topic: str, key: int, event: dict) -> None:
        payload = json.dumps(event)
        producer.produce(topic, key=str(key), value=payload)
        if rng.random() < args.dup_ratio:  # at-least-once upstream: same event delivered twice
            producer.produce(topic, key=str(key), value=payload)

    sent, start = 0, time.time()
    while running["on"] and (args.duration == 0 or time.time() - start < args.duration):
        now = datetime.now(timezone.utc)
        cust = rng.randint(1, args.customers)
        send(cfg.kafka.clicks_topic, cust, click_event(cust, now, rng, args.late_ratio))
        if rng.random() < args.order_event_ratio:
            oid = rng.randint(1, args.max_order_id)
            send(cfg.kafka.order_events_topic, oid, order_event(oid, now, rng))
        sent += 1
        producer.poll(0)
        if sent % 1000 == 0:
            log.info("progress", extra={"click_events": sent})
        time.sleep(1 / args.rate)
    producer.flush(10)
    log.info("done", extra={"click_events": sent})


if __name__ == "__main__":
    main()
