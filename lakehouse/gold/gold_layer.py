"""Gold layer: business-ready analytics tables derived from Silver.

Creates three Gold Delta tables:
  - gold_skin_concern_stats     : most common skin concerns
  - gold_product_recommendation_stats : recommendation feedback stats per product
  - gold_user_activity          : per-user behavior analytics

Usage:
    python -m lakehouse.gold.gold_layer
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.append(str(Path(__file__).resolve().parent.parent.parent))
from lakehouse.spark_session import delta_path, get_spark_session  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | gold | %(message)s")
logger = logging.getLogger("beauty.gold")


def build_skin_concern_stats(silver_df):
    return (
        silver_df.filter(F.col("event_type") == "skin_analysis")
        .filter(F.col("concern") != "unknown")
        .groupBy("concern")
        .agg(F.count("*").alias("occurrence_count"))
        .orderBy(F.desc("occurrence_count"))
    )


def build_product_recommendation_stats(silver_df):
    return (
        silver_df.filter(F.col("event_type") == "recommendation_feedback")
        .filter(F.col("feedback_rating") >= 0)
        .groupBy("product_id")
        .agg(
            F.count("*").alias("feedback_count"),
            F.round(F.avg("feedback_rating"), 2).alias("avg_rating"),
            F.sum(F.when(F.col("feedback_rating") >= 4, 1).otherwise(0)).alias("positive_count"),
        )
        .orderBy(F.desc("avg_rating"))
    )


def build_user_activity(silver_df):
    return (
        silver_df.groupBy("user_id")
        .agg(
            F.count("*").alias("total_events"),
            F.sum(F.when(F.col("event_type") == "skin_analysis", 1).otherwise(0)).alias(
                "skin_analysis_count"
            ),
            F.sum(F.when(F.col("event_type") == "product_view", 1).otherwise(0)).alias(
                "product_view_count"
            ),
            F.sum(F.when(F.col("event_type") == "recommendation_feedback", 1).otherwise(0)).alias(
                "feedback_count"
            ),
            F.max("event_timestamp").alias("last_active_at"),
        )
        .orderBy(F.desc("total_events"))
    )


def run() -> dict:
    spark = get_spark_session("beauty-gold")
    counts = {}
    try:
        silver_table_path = delta_path("silver", "beauty_events")
        try:
            silver_df = spark.read.format("delta").load(silver_table_path)
        except Exception:
            logger.warning("Silver table not found at %s — nothing to aggregate.", silver_table_path)
            return counts

        tables = {
            "gold_skin_concern_stats": build_skin_concern_stats(silver_df),
            "gold_product_recommendation_stats": build_product_recommendation_stats(silver_df),
            "gold_user_activity": build_user_activity(silver_df),
        }

        for table_name, df in tables.items():
            df = df.withColumn("_gold_computed_at", F.current_timestamp())
            table_path = delta_path("gold", table_name)
            df.write.format("delta").mode("overwrite").save(table_path)
            n = df.count()
            counts[table_name] = n
            logger.info("Wrote %d row(s) to Gold table '%s'", n, table_name)

        return counts
    finally:
        spark.stop()


if __name__ == "__main__":
    run()
