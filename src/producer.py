"""Generate synthetic transaction events and publish them to Kafka."""
from __future__ import annotations

import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import KafkaError

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
RATE = max(1, int(os.getenv("TRANSACTION_RATE_PER_SECOND", "5")))
TOPIC = "transactions"
COUNTRIES = ["FR", "US", "GB", "DE", "ES"]
MERCHANTS = ["market-01", "travel-02", "fuel-03", "electronics-04", "gaming-05"]


CHANNELS = ["web", "mobile", "store"]


def make_transaction() -> dict:
    customer = f"customer-{random.randint(1, 50):03d}"
    device_id = f"device-{random.randint(1, 100):03d}"
    usual_country = random.choice(COUNTRIES)
    suspicious = random.random() < 0.08
    country = random.choice([c for c in COUNTRIES if c != usual_country]) if suspicious and random.random() < 0.5 else usual_country
    amount = round(random.uniform(2200, 6200), 2) if suspicious and random.random() < 0.55 else round(random.uniform(3, 500), 2)
    merchant = "watchlist-merchant" if suspicious and random.random() < 0.35 else random.choice(MERCHANTS)
    channel = random.choice(CHANNELS)
    return {
        "transaction_id": str(uuid.uuid4()),
        "customer_id": customer,
        "device_id": device_id,
        "event_time": datetime.now(timezone.utc).isoformat(),
        "amount": amount,
        "currency": "EUR",
        "channel": channel,
        "merchant_id": merchant,
        "country": country,
        "usual_country": usual_country,
    }


def main() -> None:
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
                retries=10,
                acks="all",
            )
            break
        except KafkaError as exc:
            print(f"Kafka not ready ({exc}); retrying in 3s", flush=True)
            time.sleep(3)
    print(f"Publishing about {RATE} synthetic transactions/second to {TOPIC}", flush=True)
    try:
        while True:
            started = time.monotonic()
            for _ in range(RATE):
                tx = make_transaction()
                producer.send(TOPIC, key=tx["transaction_id"].encode("utf-8"), value=tx)
            producer.flush()
            time.sleep(max(0, 1 - (time.monotonic() - started)))
    except KeyboardInterrupt:
        pass
    finally:
        producer.close()


if __name__ == "__main__":
    main()
