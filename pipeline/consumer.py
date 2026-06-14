"""
Kafka consumer that ingests passenger events into Elasticsearch.
Runs as a Celery worker or standalone process.
"""

import json
import logging
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError
from elasticsearch import Elasticsearch, helpers

logger = logging.getLogger(__name__)

TOPIC = "passenger-events"
ES_INDEX = "passenger-events"
BATCH_SIZE = 1000
COMMIT_INTERVAL_SEC = 5


def build_es_action(record: dict) -> dict:
    return {
        "_index": ES_INDEX,
        "_id": record["event_id"],
        "_source": {
            **record,
            "ingested_at": datetime.now(timezone.utc).isoformat(),
        },
    }


def run_consumer(bootstrap_servers: str, es_url: str, group_id: str = "analytics-pipeline"):
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "max.poll.interval.ms": 300_000,
        }
    )
    es = Elasticsearch(es_url)
    consumer.subscribe([TOPIC])

    batch: list[dict] = []
    last_commit = datetime.now(timezone.utc).timestamp()

    logger.info("Consumer started, listening on %s", TOPIC)

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                pass
            elif msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.error("Kafka error: %s", msg.error())
            else:
                record = json.loads(msg.value())
                batch.append(build_es_action(record))

            now = datetime.now(timezone.utc).timestamp()
            if len(batch) >= BATCH_SIZE or (batch and now - last_commit >= COMMIT_INTERVAL_SEC):
                success, failed = helpers.bulk(es, batch, raise_on_error=False)
                logger.info("Indexed %d records (%d failed)", success, len(failed))
                batch.clear()
                consumer.commit(asynchronous=False)
                last_commit = now

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
