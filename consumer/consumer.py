"""Kafka consumer for beauty platform events.

Subscribes to the events topic, deserializes Avro messages against Schema
Registry, applies an additional business-rule validation pass, and writes
valid events as newline-delimited JSON to data/raw/ (the Bronze layer's
input) while routing invalid events to a dead-letter file for inspection.

Usage:
    python -m consumer.consumer --max-messages 200 --timeout 10
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import StringDeserializer

sys.path.append(str(Path(__file__).resolve().parent.parent))
from kafka.config import (  # noqa: E402
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_CONSUMER_GROUP,
    KAFKA_TOPIC_EVENTS,
    SCHEMA_PATH,
    SCHEMA_REGISTRY_URL,
)
from consumer.validation import validate_business_rules  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | consumer | %(message)s",
)
logger = logging.getLogger("beauty.consumer")

# DELTA_LAKE_BASE_PATH (already used by lakehouse/spark_session.py) points
# at the real data/ root - reuse it here too, since in the Airflow
# container consumer/ and data/ are mounted at unrelated paths, unlike a
# plain host run where they sit side by side on disk.
_DATA_ROOT = os.getenv("DELTA_LAKE_BASE_PATH") or str(
    Path(__file__).resolve().parent.parent / "data"
)
DATA_DIR = Path(_DATA_ROOT) / "raw"
VALID_EVENTS_FILE = DATA_DIR / "events_raw.jsonl"
DEAD_LETTER_FILE = DATA_DIR / "events_dead_letter.jsonl"


def _load_schema_str() -> str:
    with open(SCHEMA_PATH, "r", encoding="utf-8") as f:
        return f.read()


def build_consumer() -> DeserializingConsumer:
    schema_registry_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    avro_deserializer = AvroDeserializer(schema_registry_client, _load_schema_str())
    consumer_config = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": KAFKA_CONSUMER_GROUP,
        "key.deserializer": StringDeserializer("utf_8"),
        "value.deserializer": avro_deserializer,
        "auto.offset.reset": "earliest",
    }
    return DeserializingConsumer(consumer_config)


def _append_jsonl(path: Path, record: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


def handle_message(event: dict) -> bool:
    """Validates one deserialized event and persists it accordingly.
    Returns True if the event was valid, False if it went to the dead letter file.
    """
    violations = validate_business_rules(event)
    ingested_at = datetime.now(timezone.utc).isoformat()

    if violations:
        logger.error(
            "Rejected event %s (user=%s): %s",
            event.get("event_id"),
            event.get("user_id"),
            "; ".join(violations),
        )
        _append_jsonl(
            DEAD_LETTER_FILE,
            {"event": event, "errors": violations, "rejected_at": ingested_at},
        )
        return False

    record = dict(event)
    record["_ingested_at"] = ingested_at
    _append_jsonl(VALID_EVENTS_FILE, record)
    logger.info("Accepted event %s (%s)", event.get("event_id"), event.get("event_type"))
    return True


def run(max_messages: int, timeout: float) -> None:
    consumer = build_consumer()
    consumer.subscribe([KAFKA_TOPIC_EVENTS])
    logger.info(
        "Subscribed to '%s' as group '%s' via %s",
        KAFKA_TOPIC_EVENTS,
        KAFKA_CONSUMER_GROUP,
        KAFKA_BOOTSTRAP_SERVERS,
    )

    accepted, rejected, consumed = 0, 0, 0
    try:
        while consumed < max_messages:
            msg = consumer.poll(timeout)
            if msg is None:
                logger.info("No message received within %.1fs timeout — stopping.", timeout)
                break
            if msg.error():
                logger.error("Kafka error: %s", msg.error())
                continue

            try:
                event = msg.value()  # already deserialized + Avro-schema-validated
            except Exception as exc:  # Avro/schema-registry deserialization failure
                logger.error("Failed to deserialize message at offset %d: %s", msg.offset(), exc)
                rejected += 1
                consumed += 1
                continue

            if event is None:
                continue

            consumed += 1
            if handle_message(event):
                accepted += 1
            else:
                rejected += 1
    except KeyboardInterrupt:
        logger.info("Interrupted by user.")
    finally:
        consumer.close()

    logger.info(
        "Consumption complete. consumed=%d accepted=%d rejected=%d",
        consumed,
        accepted,
        rejected,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Beauty platform Kafka event consumer.")
    parser.add_argument("--max-messages", type=int, default=1000, help="Max messages to consume before stopping.")
    parser.add_argument("--timeout", type=float, default=10.0, help="Poll timeout in seconds before giving up.")
    args = parser.parse_args()
    run(args.max_messages, args.timeout)


if __name__ == "__main__":
    main()
