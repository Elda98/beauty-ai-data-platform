"""Bronze layer: loads raw, consumer-validated JSONL events and writes them
to a Delta table exactly as received, plus ingestion metadata. No cleaning,
no deduplication — Bronze is the immutable raw record of what arrived.

Usage:
    python -m lakehouse.bronze.bronze_layer
"""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
)

sys.path.append(str(Path(__file__).resolve().parent.parent.parent))
from lakehouse.spark_session import DELTA_LAKE_BASE_PATH, delta_path, get_spark_session  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | bronze | %(message)s")
logger = logging.getLogger("beauty.bronze")

# Reuses DELTA_LAKE_BASE_PATH (the same root lakehouse/spark_session.py
# resolves bronze/silver/gold table paths from) rather than a path derived
# from this file's own location - in the Airflow container this package
# and the data/ volume are mounted at unrelated paths.
RAW_EVENTS_PATH = os.path.join(DELTA_LAKE_BASE_PATH, "raw", "events_raw.jsonl")

# Explicit schema — enforced on read so a malformed raw file fails loudly
# instead of silently inferring the wrong types.
RAW_EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), nullable=False),
        StructField("user_id", StringType(), nullable=False),
        StructField("event_type", StringType(), nullable=False),
        StructField("skin_type", StringType(), nullable=True),
        StructField("concern", StringType(), nullable=True),
        StructField("product_category", StringType(), nullable=True),
        StructField("product_id", StringType(), nullable=True),
        StructField("feedback_rating", IntegerType(), nullable=True),
        StructField("timestamp", StringType(), nullable=False),
        StructField("_ingested_at", StringType(), nullable=False),
    ]
)


def run(raw_events_path: str = RAW_EVENTS_PATH) -> int:
    if not os.path.exists(raw_events_path):
        logger.warning("No raw events file found at %s — nothing to ingest.", raw_events_path)
        return 0

    spark = get_spark_session("beauty-bronze")
    try:
        raw_df = spark.read.schema(RAW_EVENT_SCHEMA).json(raw_events_path)
        record_count = raw_df.count()
        if record_count == 0:
            logger.info("Raw events file is empty — nothing to ingest.")
            return 0

        bronze_df = (
            raw_df.withColumn("_bronze_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.lit(os.path.basename(raw_events_path)))
        )

        table_path = delta_path("bronze", "beauty_events")
        (
            bronze_df.write.format("delta")
            .mode("append")  # schema is enforced by default; a mismatched column errors out
            .partitionBy("event_type")
            .save(table_path)
        )
        logger.info("Wrote %d record(s) to Bronze table at %s", record_count, table_path)
        return record_count
    finally:
        spark.stop()


if __name__ == "__main__":
    run()
