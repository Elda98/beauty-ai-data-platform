"""Emits OpenLineage RunEvents describing dataset/job lineage across the
whole pipeline: Kafka ingestion -> Spark Bronze -> Spark Silver -> Spark
Gold -> RAG indexing.

Uses the console transport by default (prints lineage events as JSON to
stdout/log) so no external lineage backend (e.g. Marquez) is required to
run this locally. Set OPENLINEAGE_URL to point at a real backend instead.
"""

from __future__ import annotations

import logging
import os
import uuid
from datetime import datetime, timezone

from dotenv import load_dotenv
from openlineage.client import OpenLineageClient
from openlineage.client.run import Dataset, Job, Run, RunEvent, RunState
from openlineage.client.transport.console import ConsoleConfig, ConsoleTransport

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | lineage | %(message)s")
logger = logging.getLogger("beauty.lineage")

NAMESPACE = os.getenv("OPENLINEAGE_NAMESPACE", "beauty-ai-data-platform")
OPENLINEAGE_URL = os.getenv("OPENLINEAGE_URL", "").strip()


def _build_client() -> OpenLineageClient:
    if OPENLINEAGE_URL:
        return OpenLineageClient(url=OPENLINEAGE_URL)
    logger.info("OPENLINEAGE_URL not set — using console transport (events printed, not sent).")
    return OpenLineageClient(transport=ConsoleTransport(ConsoleConfig()))


def _datasets(names: list[str]) -> list[Dataset]:
    return [Dataset(namespace=NAMESPACE, name=name) for name in names]


def _emit_job_run(
    client: OpenLineageClient,
    job_name: str,
    inputs: list[str],
    outputs: list[str],
    run_id: str,
) -> None:
    job = Job(namespace=NAMESPACE, name=job_name)
    run = Run(runId=run_id)

    start_event = RunEvent(
        eventType=RunState.START,
        eventTime=datetime.now(timezone.utc).isoformat(),
        run=run,
        job=job,
        producer="https://github.com/beauty-ai-data-platform",
        inputs=_datasets(inputs),
        outputs=_datasets(outputs),
    )
    client.emit(start_event)

    complete_event = RunEvent(
        eventType=RunState.COMPLETE,
        eventTime=datetime.now(timezone.utc).isoformat(),
        run=run,
        job=job,
        producer="https://github.com/beauty-ai-data-platform",
        inputs=_datasets(inputs),
        outputs=_datasets(outputs),
    )
    client.emit(complete_event)
    logger.info("Emitted lineage for job '%s': %s -> %s", job_name, inputs, outputs)


def emit_pipeline_lineage(run_id: str | None = None) -> None:
    """Emits one START+COMPLETE RunEvent pair per pipeline stage, chained
    by shared dataset names so a lineage backend (e.g. Marquez) can render
    the full Kafka -> Bronze -> Silver -> Gold/RAG dependency graph.
    """
    client = _build_client()
    base_run_id = run_id or str(uuid.uuid4())

    stages = [
        ("kafka_ingestion", [], ["bronze.beauty_events"]),
        ("spark_bronze_to_silver", ["bronze.beauty_events"], ["silver.beauty_events"]),
        (
            "spark_silver_to_gold",
            ["silver.beauty_events"],
            [
                "gold.gold_skin_concern_stats",
                "gold.gold_product_recommendation_stats",
                "gold.gold_user_activity",
            ],
        ),
        ("rag_indexing", ["silver.beauty_events", "documents.beauty_knowledge_base"], ["rag.faiss_index"]),
    ]

    for job_name, inputs, outputs in stages:
        # each stage gets its own run id, derived from the DAG run id, so
        # they're linkable back to one pipeline execution without colliding
        stage_run_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"{base_run_id}:{job_name}"))
        _emit_job_run(client, job_name, inputs, outputs, stage_run_id)


if __name__ == "__main__":
    emit_pipeline_lineage()
