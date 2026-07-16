# Changelog

## [1.1.0] — Live verification and bug fixes

Full end-to-end live verification of every deliverable, including running
the Airflow DAG for real (not just reviewing the DAG file). Found and fixed
real bugs surfaced only by actually running the system:

### Fixed
- Delta Lake commit files silently failing to be discovered under an
  Arabic-locale JVM (filenames rendered with Arabic-Indic digits instead of
  ASCII) — forced an English/US JVM locale in `lakehouse/spark_session.py`.
- `Cannot allocate memory` failure under PySpark's `local[*]` mode inside a
  resource-shared Docker container — reduced to `local[2]`.
- Airflow container had no project dependencies installed at all (would
  fail every task with `ModuleNotFoundError`) — added `Dockerfile.airflow`
  (JDK 17 + `requirements.txt`, CPU-only `torch` to avoid an unnecessary
  CUDA toolkit download).
- `consumer/consumer.py` and `lakehouse/bronze/bronze_layer.py` computed
  data paths relative to their own file location, which broke inside the
  Airflow container (code and `data/` mounted at unrelated paths) —
  switched both to resolve paths via `DELTA_LAKE_BASE_PATH`.
- `rag/ingestion.py` defined but never read the `RAG_DOCS_PATH` environment
  variable — wired it in.
- Great Expectations suite checked `feedback_rating` against pandas
  `int64`, but Spark's `IntegerType` round-trips to `int32` — corrected the
  expectation to match the real observed dtype.
- Removed orphaned pre-fix Delta artifacts (Arabic-digit-named commit/part
  files) left over in `data/bronze/` from before the locale fix.

### Verified (real, not assumed)
- Kafka producer/consumer against a live broker + Schema Registry.
- Bronze/Silver (real `DeltaTable.merge()`)/Gold, both via direct script
  execution and via the Airflow DAG.
- RAG pipeline end-to-end with real queries against a real FAISS index.
- Great Expectations: 18/18 expectations passing against the real Silver
  table.
- OpenLineage: real `RunEvent`s emitted for all 4 pipeline stages.
- Airflow: a complete DAG run with all 8 tasks reaching `success` from a
  single `airflow dags trigger` command.
- Full pytest suite: 10/10 passing.

## [1.0.0] — Initial implementation

### Added
- **Ingestion**: Kafka producer/consumer with Avro serialization, Schema
  Registry integration, and a Pydantic business-rule validation layer with
  dead-letter routing for invalid events.
- **Delta Lakehouse**: Bronze (raw append, schema-enforced), Silver
  (dedup + Delta `MERGE` upsert on `event_id`, plus a controlled
  schema-evolution helper), Gold (3 aggregated analytics tables).
- **RAG Pipeline**: document ingestion, recursive chunking, Sentence-
  Transformer embeddings, FAISS vector index, BM25 keyword index, hybrid
  retrieval via Reciprocal Rank Fusion, cross-encoder reranking.
- **Orchestration**: an 8-task Airflow DAG connecting every stage above,
  with a Great Expectations quality gate between Silver and Gold/RAG.
- **Quality & Lineage**: a Great Expectations checkpoint (existence, null,
  duplicate, type, and range checks) and OpenLineage event emission
  describing the Kafka → Spark → Delta → RAG dependency chain.
- Docker Compose stack: Kafka (KRaft), Schema Registry, Postgres, Airflow.
- Unit test suite (`tests/`) for consumer validation and the RAG pipeline's
  non-model-dependent stages.
