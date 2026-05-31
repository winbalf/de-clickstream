#!/usr/bin/env python3
"""Publish synthetic clickstream events to Kafka."""
from __future__ import annotations

import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from faker import Faker
from kafka import KafkaProducer

CAMPAIGNS = [
    "camp_search_brand",
    "camp_social_retarget",
    "camp_email_newsletter",
    "camp_display_awareness",
]
PAGES = ["/", "/products", "/products/123", "/cart", "/checkout"]


def build_event(fake: Faker, user_id: str, session_id: str) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": user_id,
        "session_id": session_id,
        "campaign_id": random.choice(CAMPAIGNS),
        "page_url": random.choice(PAGES),
        "event_type": "page_view",
        "event_ts": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "referrer": random.choice(["https://google.com", "https://news.ycombinator.com", ""]),
        "user_agent": fake.user_agent(),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC_CLICKS", "clicks.raw"))
    parser.add_argument("--count", type=int, default=200)
    parser.add_argument("--rate", type=float, default=10.0, help="events per second")
    parser.add_argument("--jsonl", help="replay events from file instead of generating")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
    )
    fake = Faker()

    def events():
        if args.jsonl:
            with open(args.jsonl, encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        yield json.loads(line)
        else:
            sessions: dict[str, str] = {}
            for _ in range(args.count):
                uid = f"u_{random.randint(1, 500)}"
                if uid not in sessions or random.random() < 0.15:
                    sessions[uid] = f"s_{uuid.uuid4().hex[:12]}"
                yield build_event(fake, uid, sessions[uid])

    delay = 1.0 / args.rate if args.rate > 0 else 0
    sent = 0
    for ev in events():
        producer.send(args.topic, key=ev["user_id"], value=ev)
        sent += 1
        if delay:
            time.sleep(delay)
    producer.flush()
    print(f"Published {sent} events to {args.topic} @ {args.bootstrap_servers}")


if __name__ == "__main__":
    main()
