"""Kafka producer generating realistic beauty-platform interaction events,
serialized with Avro and validated against Confluent Schema Registry before
being sent.

Usage:
    python -m producer.producer --count 200 --interval 0.05
"""

from __future__ import annotations

import argparse
import logging
import random
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from time import sleep

from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer

sys.path.append(str(Path(__file__).resolve().parent.parent))
from kafka.config import (  # noqa: E402
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_EVENTS,
    SCHEMA_PATH,
    SCHEMA_REGISTRY_URL,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | producer | %(message)s",
)
logger = logging.getLogger("beauty.producer")

EVENT_TYPES = ["skin_analysis", "product_view", "recommendation_feedback"]
SKIN_TYPES = ["oily", "dry", "combination", "normal", "sensitive"]
CONCERNS = ["acne", "wrinkles", "dark_spots", "redness", "dryness", "large_pores"]
PRODUCT_CATEGORIES = ["moisturizer", "cleanser", "serum", "sunscreen", "toner", "mask"]


def _load_schema_str() -> str:
    with open(SCHEMA_PATH, "r", encoding="utf-8") as f:
        return f.read()


def generate_event() -> dict:
    """Builds one realistic, schema-shaped beauty platform event.

    Field presence is conditioned on event_type, mirroring how a real
    frontend would only send the fields relevant to that interaction.
    """
    event_type = random.choice(EVENT_TYPES)
    event = {
        "event_id": str(uuid.uuid4()),
        "user_id": f"user_{random.randint(1, 500):04d}",
        "event_type": event_type,
        "skin_type": None,
        "concern": None,
        "product_category": None,
        "product_id": None,
        "feedback_rating": None,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

    if event_type == "skin_analysis":
        event["skin_type"] = random.choice(SKIN_TYPES)
        event["concern"] = random.choice(CONCERNS)
    elif event_type == "product_view":
        event["product_category"] = random.choice(PRODUCT_CATEGORIES)
        event["product_id"] = f"prod_{random.randint(1, 120):04d}"
    elif event_type == "recommendation_feedback":
        event["product_id"] = f"prod_{random.randint(1, 120):04d}"
        event["feedback_rating"] = random.randint(1, 5)

    return event


def delivery_report(err, msg) -> None:
    if err is not None:
        logger.error("Delivery failed for record %s: %s", msg.key(), err)
        return
    logger.info(
        "Delivered event to %s [partition %d] @ offset %d",
        msg.topic(),
        msg.partition(),
        msg.offset(),
    )


def build_producer() -> SerializingProducer:
    schema_registry_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    avro_serializer = AvroSerializer(
        schema_registry_client,
        _load_schema_str(),
    )
    producer_config = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "key.serializer": StringSerializer("utf_8"),
        "value.serializer": avro_serializer,
    }
    return SerializingProducer(producer_config)


def run(count: int, interval: float) -> None:
    producer = build_producer()
    logger.info(
        "Producing %d event(s) to topic '%s' via %s",
        count,
        KAFKA_TOPIC_EVENTS,
        KAFKA_BOOTSTRAP_SERVERS,
    )

    sent = 0
    for _ in range(count):
        event = generate_event()
        try:
            producer.produce(
                topic=KAFKA_TOPIC_EVENTS,
                key=event["user_id"],
                value=event,
                on_delivery=delivery_report,
            )
            producer.poll(0)
            sent += 1
        except (BufferError, ValueError) as exc:
            logger.error("Failed to enqueue event %s: %s", event["event_id"], exc)
        sleep(interval)

    logger.info("Flushing producer...")
    producer.flush(timeout=10)
    logger.info("Done. %d/%d events enqueued.", sent, count)


def main() -> None:
    parser = argparse.ArgumentParser(description="Beauty platform Kafka event producer.")
    parser.add_argument("--count", type=int, default=100, help="Number of events to produce.")
    parser.add_argument("--interval", type=float, default=0.05, help="Seconds to sleep between events.")
    args = parser.parse_args()
    run(args.count, args.interval)


if __name__ == "__main__":
    main()
