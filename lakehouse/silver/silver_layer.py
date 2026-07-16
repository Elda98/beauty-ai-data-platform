"""Silver layer: reads Bronze, deduplicates, validates required fields,
casts types, fills missing values, and **merges** (not appends) into the
Silver Delta table keyed on event_id — so re-running this job after Bronze
receives the same event twice (a realistic Kafka at-least-once scenario)
does not create duplicate Silver rows.

Usage:
    python -m lakehouse.silver.silver_layer
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, functions as F

sys.path.append(str(Path(__file__).resolve().parent.parent.parent))
from lakehouse.spark_session import delta_path, get_spark_session  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | silver | %(message)s")
logger = logging.getLogger("beauty.silver")

REQUIRED_FIELDS = ["event_id", "user_id", "event_type", "timestamp"]


def _clean(bronze_df: DataFrame) -> DataFrame:
    """Dedup, drop rows missing required fields, cast types, fill defaults."""
    deduped = bronze_df.dropDuplicates(["event_id"])

    valid = deduped
    for field in REQUIRED_FIELDS:
        valid = valid.filter(F.col(field).isNotNull())

    cleaned = (
        valid.withColumn("event_timestamp", F.to_timestamp("timestamp"))
        .withColumn("feedback_rating", F.coalesce(F.col("feedback_rating"), F.lit(-1)))
        .withColumn("skin_type", F.coalesce(F.col("skin_type"), F.lit("unknown")))
        .withColumn("concern", F.coalesce(F.col("concern"), F.lit("unknown")))
        .withColumn("product_category", F.coalesce(F.col("product_category"), F.lit("unknown")))
        .withColumn("product_id", F.coalesce(F.col("product_id"), F.lit("unknown")))
        .select(
            "event_id",
            "user_id",
            "event_type",
            "skin_type",
            "concern",
            "product_category",
            "product_id",
            "feedback_rating",
            "event_timestamp",
        )
        .withColumn("_silver_processed_at", F.current_timestamp())
    )
    return cleaned


def run() -> int:
    spark = get_spark_session("beauty-silver")
    try:
        bronze_table_path = delta_path("bronze", "beauty_events")
        try:
            bronze_df = spark.read.format("delta").load(bronze_table_path)
        except Exception:
            logger.warning("Bronze table not found at %s — nothing to process.", bronze_table_path)
            return 0

        clean_df = _clean(bronze_df)
        record_count = clean_df.count()
        if record_count == 0:
            logger.info("No valid records to merge into Silver after cleaning.")
            return 0

        silver_table_path = delta_path("silver", "beauty_events")

        if DeltaTable.isDeltaTable(spark, silver_table_path):
            silver_table = DeltaTable.forPath(spark, silver_table_path)
            (
                silver_table.alias("silver")
                .merge(clean_df.alias("bronze_clean"), "silver.event_id = bronze_clean.event_id")
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )
            logger.info("MERGE complete: upserted %d record(s) into Silver.", record_count)
        else:
            clean_df.write.format("delta").mode("overwrite").partitionBy("event_type").save(
                silver_table_path
            )
            logger.info("Created Silver table with %d initial record(s).", record_count)

        return record_count
    finally:
        spark.stop()


def evolve_schema_add_column(column_name: str, default_value: str = "n/a") -> None:
    """Demonstrates **controlled** schema evolution: explicitly adding a new
    column to the Silver table via mergeSchema=true. This is a deliberate,
    separately-invoked operation — the default `run()` above enforces the
    existing schema strictly and will error on an unexpected column, which
    is the correct default behavior for an automated pipeline.
    """
    spark = get_spark_session("beauty-silver-evolution")
    try:
        silver_table_path = delta_path("silver", "beauty_events")
        df = spark.read.format("delta").load(silver_table_path)
        evolved = df.withColumn(column_name, F.lit(default_value))
        evolved.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(
            silver_table_path
        )
        logger.info("Schema evolved: added column '%s' to Silver table.", column_name)
    finally:
        spark.stop()


if __name__ == "__main__":
    run()
