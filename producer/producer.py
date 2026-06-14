"""
High-throughput passenger record producer.
Simulates the ingestion load from the Jarfpouyan analytics platform
(30,000 records/sec peak across airline, rail, and intercity bus).
"""

import json
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "passenger-events"
RECORDS_PER_SECOND = 30_000
BATCH_SIZE = 500

TRANSPORT_MODES = ["airline", "rail", "bus"]
SEAT_CLASSES = {"airline": ["economy", "business", "first"], "rail": ["standard", "first"], "bus": ["standard"]}
ROUTES = {
    "airline": [("THR", "MHD"), ("THR", "SYZ"), ("THR", "AWZ"), ("IFN", "MHD")],
    "rail": [("Tehran", "Isfahan"), ("Tehran", "Mashhad"), ("Tehran", "Tabriz")],
    "bus": [("Tehran", "Rasht"), ("Tehran", "Qom"), ("Isfahan", "Shiraz")],
}


def make_record(mode: str) -> dict:
    origin, dest = random.choice(ROUTES[mode])
    return {
        "event_id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "transport_mode": mode,
        "passenger_id": f"PAX-{random.randint(100_000, 999_999)}",
        "route": {"origin": origin, "destination": dest},
        "seat_class": random.choice(SEAT_CLASSES[mode]),
        "fare": round(random.uniform(10, 500), 2),
        "currency": "IRR",
        "load_factor": round(random.uniform(0.4, 1.0), 3),
        "carrier_id": f"CARRIER-{random.randint(1, 20):03d}",
    }


def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")


def run():
    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS, "linger.ms": 5, "batch.size": 65536})
    interval = BATCH_SIZE / RECORDS_PER_SECOND
    total = 0

    print(f"Producing at ~{RECORDS_PER_SECOND:,} records/sec in batches of {BATCH_SIZE}")

    while True:
        start = time.monotonic()

        for _ in range(BATCH_SIZE):
            mode = random.choice(TRANSPORT_MODES)
            record = make_record(mode)
            producer.produce(TOPIC, key=record["passenger_id"], value=json.dumps(record), callback=delivery_report)

        producer.poll(0)
        total += BATCH_SIZE

        elapsed = time.monotonic() - start
        sleep_for = max(0.0, interval - elapsed)
        if sleep_for > 0:
            time.sleep(sleep_for)

        if total % 100_000 == 0:
            print(f"Produced {total:,} records")


if __name__ == "__main__":
    run()
