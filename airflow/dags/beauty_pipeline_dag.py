"""End-to-end orchestration DAG for the beauty AI data platform:

    produce_events -> consume_events -> bronze -> silver -> gold
                                                            -> rag_index
                    -> quality_gate (validates Silver before Gold/RAG run)

The quality gate sits between Silver and Gold/RAG: if Great Expectations
finds the Silver table doesn't meet its expectations, downstream
aggregation and indexing tasks never run, and Airflow marks the run failed
rather than silently propagating bad data.
"""

from __future__ import annotations

import logging
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

PROJECT_ROOT = Path("/opt/airflow/project")
if str(PROJECT_ROOT) not in sys.path:
    sys.path.append(str(PROJECT_ROOT))

logger = logging.getLogger("airflow.task")

default_args = {
    "owner": "beauty-data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "email_on_failure": False,
}


def _task_produce_events(**context) -> None:
    from producer.producer import run as produce_run

    produce_run(count=150, interval=0.0)


def _task_consume_events(**context) -> None:
    from consumer.consumer import run as consume_run

    consume_run(max_messages=1000, timeout=5.0)


def _task_bronze(**context) -> None:
    from lakehouse.bronze.bronze_layer import run as bronze_run

    count = bronze_run()
    logger.info("Bronze layer wrote %d record(s)", count)


def _task_silver(**context) -> None:
    from lakehouse.silver.silver_layer import run as silver_run

    count = silver_run()
    logger.info("Silver layer merged %d record(s)", count)


def _task_quality_gate(**context) -> None:
    from quality.validations import run_checkpoint

    result = run_checkpoint()
    if not result.success:
        raise ValueError(
            "Great Expectations checkpoint failed — halting pipeline before "
            "Gold aggregation / RAG indexing run on unvalidated data."
        )
    logger.info("Quality gate passed.")


def _task_gold(**context) -> None:
    from lakehouse.gold.gold_layer import run as gold_run

    counts = gold_run()
    logger.info("Gold layer table row counts: %s", counts)


def _task_rag_index(**context) -> None:
    from rag.app import RAGPipeline

    pipeline = RAGPipeline()
    pipeline.build()
    logger.info("RAG index rebuilt with %d chunks.", len(pipeline.chunks))


def _task_emit_lineage(**context) -> None:
    from quality.lineage import emit_pipeline_lineage

    emit_pipeline_lineage(run_id=context["run_id"])


with DAG(
    dag_id="beauty_pipeline_dag",
    description="Kafka -> Bronze -> Silver -> Quality Gate -> Gold + RAG indexing",
    default_args=default_args,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["beauty-ai-data-platform"],
) as dag:
    produce_events = PythonOperator(
        task_id="produce_events",
        python_callable=_task_produce_events,
    )

    consume_events = PythonOperator(
        task_id="consume_events",
        python_callable=_task_consume_events,
    )

    bronze = PythonOperator(
        task_id="bronze_layer",
        python_callable=_task_bronze,
    )

    silver = PythonOperator(
        task_id="silver_layer",
        python_callable=_task_silver,
    )

    quality_gate = PythonOperator(
        task_id="quality_gate",
        python_callable=_task_quality_gate,
    )

    gold = PythonOperator(
        task_id="gold_layer",
        python_callable=_task_gold,
    )

    rag_index = PythonOperator(
        task_id="rag_index",
        python_callable=_task_rag_index,
    )

    emit_lineage = PythonOperator(
        task_id="emit_lineage",
        python_callable=_task_emit_lineage,
        trigger_rule="all_done",  # emit lineage (including FAIL events) even if upstream failed
    )

    produce_events >> consume_events >> bronze >> silver >> quality_gate
    quality_gate >> gold >> emit_lineage
    quality_gate >> rag_index >> emit_lineage
