"""Great Expectations quality gate for the Silver `beauty_events` table.

Reads Silver as a pandas DataFrame (the table is small enough in this
project for that to be practical) and runs an expectation suite covering
column existence, null checks, duplicate checks, data type validation, and
value-range rules. `run_checkpoint()` returns a simple pass/fail result the
Airflow DAG uses to decide whether Gold aggregation and RAG indexing may
proceed.
"""

from __future__ import annotations

import logging
import sys
from dataclasses import dataclass, field
from pathlib import Path

import great_expectations as ge

sys.path.append(str(Path(__file__).resolve().parent.parent))
from lakehouse.spark_session import delta_path, get_spark_session  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | quality | %(message)s")
logger = logging.getLogger("beauty.quality")

REQUIRED_COLUMNS = [
    "event_id",
    "user_id",
    "event_type",
    "skin_type",
    "concern",
    "product_category",
    "product_id",
    "feedback_rating",
    "event_timestamp",
]
VALID_EVENT_TYPES = ["skin_analysis", "product_view", "recommendation_feedback"]


@dataclass
class CheckpointResult:
    success: bool
    expectation_results: list[dict] = field(default_factory=list)

    def summary(self) -> str:
        passed = sum(1 for r in self.expectation_results if r["success"])
        total = len(self.expectation_results)
        return f"{passed}/{total} expectations passed"


def _load_silver_pandas():
    spark = get_spark_session("beauty-quality-gate")
    try:
        silver_path = delta_path("silver", "beauty_events")
        df = spark.read.format("delta").load(silver_path)
        return df.toPandas()
    finally:
        spark.stop()


def build_expectation_results(pandas_df) -> list[dict]:
    ge_df = ge.from_pandas(pandas_df)
    results: list[dict] = []

    def _record(expectation_name: str, result) -> None:
        results.append(
            {
                "expectation": expectation_name,
                "success": bool(result["success"]),
                "result": result.get("result", {}),
            }
        )

    # --- Column existence ---
    for column in REQUIRED_COLUMNS:
        _record(f"expect_column_to_exist:{column}", ge_df.expect_column_to_exist(column))

    # --- Null checks on fields that must always be present ---
    for column in ["event_id", "user_id", "event_type", "event_timestamp"]:
        _record(
            f"expect_column_values_to_not_be_null:{column}",
            ge_df.expect_column_values_to_not_be_null(column),
        )

    # --- Duplicate check ---
    _record(
        "expect_column_values_to_be_unique:event_id",
        ge_df.expect_column_values_to_be_unique("event_id"),
    )

    # --- Data type validation ---
    _record(
        "expect_column_values_to_be_of_type:event_id:str",
        ge_df.expect_column_values_to_be_of_type("event_id", "str"),
    )
    _record(
        "expect_column_values_to_be_of_type:feedback_rating:int",
        # Spark's IntegerType round-trips to pandas int32, not int64 (that's
        # LongType) - verified against the real Silver table's actual dtype.
        ge_df.expect_column_values_to_be_of_type("feedback_rating", "int32"),
    )

    # --- Value range / enum rules ---
    _record(
        "expect_column_values_to_be_in_set:event_type",
        ge_df.expect_column_values_to_be_in_set("event_type", VALID_EVENT_TYPES),
    )
    _record(
        "expect_column_values_to_be_between:feedback_rating",
        ge_df.expect_column_values_to_be_between("feedback_rating", min_value=-1, max_value=5),
    )

    return results


def run_checkpoint() -> CheckpointResult:
    """Loads Silver and runs the full expectation suite against it.
    Returns a CheckpointResult whose `.success` is False if any expectation
    failed, or if the Silver table doesn't exist / is empty (fail-closed).
    """
    try:
        pandas_df = _load_silver_pandas()
    except Exception as exc:
        logger.error("Could not load Silver table for validation: %s", exc)
        return CheckpointResult(success=False, expectation_results=[])

    if pandas_df.empty:
        logger.warning("Silver table is empty — quality gate fails closed.")
        return CheckpointResult(success=False, expectation_results=[])

    results = build_expectation_results(pandas_df)
    overall_success = all(r["success"] for r in results)

    checkpoint_result = CheckpointResult(success=overall_success, expectation_results=results)
    for r in results:
        level = logging.INFO if r["success"] else logging.ERROR
        logger.log(level, "%s -> %s", r["expectation"], "PASS" if r["success"] else "FAIL")
    logger.info("Checkpoint result: %s", checkpoint_result.summary())

    return checkpoint_result


if __name__ == "__main__":
    result = run_checkpoint()
    print(result.summary())
    sys.exit(0 if result.success else 1)
