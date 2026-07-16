"""Shared SparkSession builder configured for Delta Lake."""

from __future__ import annotations

import os

from dotenv import load_dotenv

load_dotenv()

# Must be set before the JVM launches (pyspark spawns it lazily on first
# getOrCreate(), so setting it here is early enough). On a machine whose
# Windows locale is non-English (e.g. Arabic), the JVM's default locale
# makes Java's numeric formatters render digits as locale-specific numerals
# (e.g. Arabic-Indic ٠١٢...) instead of ASCII. Delta Lake zero-pads its
# commit-log filenames (00000000000000000000.json) using that same
# locale-sensitive formatting, but then discovers/parses those filenames
# with an ASCII-only pattern — under a non-English locale this mismatch
# means Delta can never find its own just-written commit file, and silently
# retries forever (indistinguishable from a hang) instead of erroring.
os.environ.setdefault("JAVA_TOOL_OPTIONS", "-Duser.language=en -Duser.country=US")

from delta import configure_spark_with_delta_pip  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

SPARK_MASTER_URL = os.getenv("SPARK_MASTER_URL", "local[*]")
DELTA_LAKE_BASE_PATH = os.getenv("DELTA_LAKE_BASE_PATH", "./data")


def get_spark_session(app_name: str = "beauty-lakehouse") -> SparkSession:
    """Builds a SparkSession with the Delta Lake extension and catalog wired in."""
    builder = (
        SparkSession.builder.appName(app_name)
        .master(SPARK_MASTER_URL)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        # Pins the driver to loopback so JVM networking doesn't hang resolving
        # a hostname on machines with unusual/virtual network adapters (e.g. a
        # mobile-hotspot virtual NIC) where reverse DNS is slow or fails.
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.extraJavaOptions", "-Djava.net.preferIPv4Stack=true")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def delta_path(layer: str, table: str) -> str:
    """Resolves the on-disk Delta table path for a given layer (bronze/silver/gold)."""
    return os.path.join(DELTA_LAKE_BASE_PATH, layer, table)
