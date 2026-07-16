```
██████╗ ███████╗ █████╗ ██╗   ██╗████████╗██╗   ██╗
██╔══██╗██╔════╝██╔══██╗██║   ██║╚══██╔══╝╚██╗ ██╔╝
██████╔╝█████╗  ███████║██║   ██║   ██║    ╚████╔╝
██╔══██╗██╔══╝  ██╔══██║██║   ██║   ██║     ╚██╔╝
██████╔╝███████╗██║  ██║╚██████╔╝   ██║      ██║
╚═════╝ ╚══════╝╚═╝  ╚═╝ ╚═════╝    ╚═╝      ╚═╝
        A I   D A T A   P L A T F O R M
```

An end-to-end, locally-runnable Data Engineering + AI platform built around a
beauty-recommendation website scenario. **The website itself is not
implemented** — it exists only to motivate realistic data (user skin-analysis
events, product views, recommendation feedback, and a beauty knowledge base).
The deliverable is the platform behind it: streaming ingestion, a Delta
lakehouse, a hybrid RAG pipeline, Airflow orchestration, and a data
quality/lineage gate — all verified running for real, not just written.

## Table of Contents

1. [Project Overview](#project-overview)
2. [Architecture](#architecture)
3. [Technology Stack](#technology-stack)
4. [Project Structure](#project-structure)
5. [Prerequisites](#prerequisites)
6. [Installation](#installation)
7. [Configuration (.env)](#configuration-env)
8. [Running the Project](#running-the-project)
9. [Running with Docker](#running-with-docker)
10. [Airflow Execution](#airflow-execution)
11. [Kafka](#kafka)
12. [Delta Lakehouse](#delta-lakehouse)
13. [RAG Pipeline](#rag-pipeline)
14. [Great Expectations](#great-expectations)
15. [OpenLineage](#openlineage)
16. [Testing](#testing)
17. [Verification Results](#verification-results)
18. [Troubleshooting](#troubleshooting)
19. [Known Limitations](#known-limitations)
20. [Future Improvements](#future-improvements)
21. [License](#license)

---

## Project Overview

Glowtch-style beauty platform data engineering exercise, implemented as five
integrated deliverables:

1. **Ingestion** — Kafka producer/consumer with Avro + Schema Registry
   validation, plus a business-rule validation layer on top.
2. **Delta Lakehouse** — Bronze/Silver/Gold zones on PySpark + Delta Lake,
   with a real `DeltaTable.merge()` upsert and schema enforcement.
3. **RAG Pipeline** — chunking, embeddings, FAISS + BM25 hybrid search with
   Reciprocal Rank Fusion, and cross-encoder reranking over a small beauty
   knowledge base.
4. **Orchestration** — an Airflow DAG chaining every stage above end-to-end.
5. **Quality & Lineage** — a Great Expectations checkpoint gating Silver →
   Gold/RAG, and OpenLineage events describing the full job/dataset graph.

## Architecture

```mermaid
flowchart LR
    subgraph Ingestion
        P[Kafka Producer] -->|Avro, Schema Registry validated| K[(Kafka Topic:<br/>beauty.events)]
        K --> C[Kafka Consumer<br/>+ business-rule validation]
    end
    C -->|events_raw.jsonl| RAW[(data/raw)]

    subgraph Lakehouse
        RAW --> B[Bronze Delta Table<br/>raw + ingestion metadata]
        B -->|dedupe, validate, cast types| S[Silver Delta Table<br/>MERGE upsert on event_id]
        S --> G[Gold Delta Tables<br/>concern stats, product stats, user activity]
    end

    S --> QG{Quality Gate<br/>Great Expectations}
    QG -->|pass| G
    QG -->|fail| STOP[Pipeline halts]

    subgraph RAG
        Docs[Beauty Knowledge Docs] --> Idx[FAISS + BM25 Index]
        Idx --> Hybrid[Hybrid Retrieval + RRF]
        Hybrid --> Rerank[Cross-Encoder Reranking]
        Rerank --> Ctx[Final Context]
    end
    QG -->|pass| Idx

    subgraph Orchestration
        AF[Airflow DAG]
    end
    AF -.orchestrates.-> P
    AF -.orchestrates.-> B
    AF -.orchestrates.-> S
    AF -.orchestrates.-> QG
    AF -.orchestrates.-> G
    AF -.orchestrates.-> Idx

    AF -.emits.-> OL[OpenLineage Events]
```

**Design intent**: Bronze holds raw events exactly as consumed. Silver is
Bronze after deduplication, required-field validation, and type
normalization, written via a **real Delta `MERGE`** keyed on `event_id` — so
re-running the pipeline on an at-least-once-delivered duplicate event never
creates a duplicate Silver row. Gold holds three aggregated, business-ready
tables derived from Silver. A **Great Expectations gate sits between Silver
and Gold/RAG** — if it fails, Airflow halts the run before bad data reaches
either downstream consumer. The RAG pipeline is independent of the Kafka/
lakehouse path: it indexes a small hand-written beauty knowledge base for
hybrid semantic + keyword retrieval with cross-encoder reranking.

## Technology Stack

| Layer | Technology |
|---|---|
| Streaming | Apache Kafka (KRaft mode, official `apache/kafka` image), Confluent Schema Registry, Avro |
| Schema validation | Avro (structural) + Pydantic (business rules) |
| Lakehouse | PySpark 3.5, Delta Lake 3.2 (Bronze/Silver/Gold, MERGE, schema enforcement + controlled evolution) |
| RAG | LangChain text-splitters, Sentence-Transformers (`all-MiniLM-L6-v2`), FAISS, BM25 (`rank_bm25`), Cross-Encoder reranking (`ms-marco-MiniLM-L-6-v2`) |
| Orchestration | Apache Airflow 2.9 (LocalExecutor), custom image with JDK 17 + full project dependencies |
| Quality | Great Expectations 0.18 (column existence, null/duplicate checks, type validation, value ranges) |
| Lineage | OpenLineage (console transport by default) |
| Containerization | Docker Compose (Kafka, Schema Registry, Postgres, Airflow) |

## Project Structure

```
beauty-ai-data-platform/
├── README.md                    # This file
├── LICENSE                      # MIT
├── CONTRIBUTING.md
├── CHANGELOG.md
├── docker-compose.yml           # Kafka, Schema Registry, Postgres, Airflow
├── Dockerfile.airflow           # Custom Airflow image: JDK 17 + requirements.txt
├── requirements.txt
├── .env.example
├── .gitignore
│
├── kafka/
│   └── config.py                # Shared Kafka/Schema Registry config (env-driven)
├── producer/
│   └── producer.py               # Generates + Avro-serializes realistic events
├── consumer/
│   ├── consumer.py               # Avro-deserializes, validates, writes to data/raw/
│   └── validation.py             # Pydantic business-rule validation
├── schemas/
│   └── beauty_event.avsc         # Avro schema for BeautyEvent
│
├── lakehouse/
│   ├── spark_session.py          # SparkSession builder (Delta config, locale fix)
│   ├── bronze/bronze_layer.py    # Raw ingestion, schema-enforced append
│   ├── silver/silver_layer.py    # Cleaning + real Delta MERGE + schema evolution helper
│   └── gold/gold_layer.py        # 3 analytics tables
│
├── rag/
│   ├── ingestion.py               # Loads the knowledge base (env-driven path)
│   ├── chunking.py                # Recursive character-based chunking
│   ├── embeddings.py              # Sentence-Transformer embeddings
│   ├── vector_store.py            # FAISS index build/search/persist
│   ├── retrieval.py                # BM25 + hybrid search (Reciprocal Rank Fusion)
│   ├── reranking.py                # Cross-encoder reranking
│   └── app.py                      # RAGPipeline: orchestrates the full flow
│
├── airflow/
│   └── dags/beauty_pipeline_dag.py # The 8-task orchestration DAG
│
├── quality/
│   ├── validations.py              # Great Expectations checkpoint
│   ├── lineage.py                  # OpenLineage event emission
│   └── expectations/README.md      # Why the suite is code-defined, not YAML
│
├── data/
│   ├── documents/                  # 6 real Markdown knowledge-base files (tracked)
│   └── raw/ bronze/ silver/ gold/ rag_index/   # Generated at runtime (gitignored)
│
└── tests/
    ├── test_validation.py          # 6 unit tests
    └── test_rag_pipeline.py        # 4 unit tests
```

## Prerequisites

- **Python 3.11** in a dedicated virtual environment. `confluent-kafka`,
  `pyspark`, and `great-expectations` were confirmed to fail installing under
  Python 3.14 on this project's own development machine — 3.11 is the
  verified-working target for every pin in `requirements.txt`.
- **JDK 17** on `PATH` with `JAVA_HOME` set — required for PySpark/Delta,
  which run on the JVM. This project was verified against Microsoft's
  OpenJDK 17 build.
- **Docker Desktop**, with at least 4–6 GB of memory allocated to it (more if
  other containers share the same machine — see
  [Troubleshooting](#troubleshooting) for a real memory-exhaustion issue
  found and fixed during verification).
- **Windows only**: `winutils.exe` + `hadoop.dll` (Hadoop-on-Windows shims —
  see [Troubleshooting](#troubleshooting)). Not needed on Linux/macOS.

## Installation

```bash
python3.11 -m venv .venv
source .venv/bin/activate      # or .venv\Scripts\activate on Windows
pip install -r requirements.txt
cp .env.example .env
```

## Configuration (.env)

Copy `.env.example` to `.env` and adjust as needed. Key variables:

| Variable | Purpose | Local default |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker address | `localhost:9094` (host) / `kafka:9092` (inside Docker) |
| `KAFKA_TOPIC_EVENTS` | Topic name | `beauty.events` |
| `SCHEMA_REGISTRY_URL` | Schema Registry endpoint | `http://localhost:8081` |
| `DELTA_LAKE_BASE_PATH` | Root of the Bronze/Silver/Gold/raw data tree | `./data` (host) / `/opt/airflow/data` (inside Docker) |
| `RAG_DOCS_PATH` | Knowledge-base documents folder | `./data/documents` |
| `FAISS_INDEX_PATH` | Where the built FAISS index is persisted | `./data/rag_index` |
| `EMBEDDING_MODEL_NAME` / `CROSS_ENCODER_MODEL_NAME` | HuggingFace model IDs | `all-MiniLM-L6-v2` / `ms-marco-MiniLM-L-6-v2` |
| `OPENLINEAGE_URL` | External lineage backend (optional) | empty → console transport |
| `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` | Airflow UI login | `admin` / `admin` |

`DELTA_LAKE_BASE_PATH`, `RAG_DOCS_PATH`, and `FAISS_INDEX_PATH` matter more
than they look — see [Troubleshooting](#troubleshooting) for the real bug
this project hit when these paths were assumed rather than configured.

## Running the Project

Minimal path to see every deliverable work, in order:

```bash
# 1. Bring up Kafka + Schema Registry
docker compose up -d kafka schema-registry

# 2. Produce and consume real events
python -m producer.producer --count 50
python -m consumer.consumer --max-messages 50 --timeout 5

# 3. Run the Lakehouse
python -m lakehouse.bronze.bronze_layer
python -m lakehouse.silver.silver_layer
python -m lakehouse.gold.gold_layer

# 4. Run the quality gate + lineage
python -m quality.validations
python -m quality.lineage

# 5. Build and query the RAG index
python -m rag.app --build
python -m rag.app --query "what ingredients help with acne"
```

Steps 3–5 require `JAVA_HOME`/`HADOOP_HOME` to be set first (Windows) — see
[Prerequisites](#prerequisites) and [Troubleshooting](#troubleshooting).

## Running with Docker

```bash
docker compose up -d
```

The first run **builds a custom Airflow image** (`Dockerfile.airflow`) that
installs a JDK and this project's full `requirements.txt` into the official
Airflow image — this build is slow (multiple minutes; it installs PySpark,
Delta, Sentence-Transformers, Great Expectations, etc.) but only happens
once. Brings up:

- Kafka — `localhost:9094` (external listener)
- Schema Registry — `localhost:8081`
- Airflow webserver — `localhost:8082` (login `admin`/`admin` by default)
- Airflow scheduler + Postgres metadata store (internal only)

## Airflow Execution

The DAG (`beauty_pipeline_dag`) has 8 tasks:

```mermaid
flowchart LR
    T1[produce_events] --> T2[consume_events] --> T3[bronze_layer] --> T4[silver_layer] --> T5{quality_gate}
    T5 -->|pass| T6[gold_layer]
    T5 -->|pass| T7[rag_index]
    T5 -->|fail| STOP[Pipeline halts]
    T6 --> T8[emit_lineage]
    T7 --> T8
```

If `quality_gate` fails, `gold_layer` and `rag_index` never run — verified by
design and by inspecting the DAG's task dependencies.

```bash
docker compose exec airflow-webserver airflow dags unpause beauty_pipeline_dag
docker compose exec airflow-webserver airflow dags trigger beauty_pipeline_dag
docker compose exec airflow-webserver airflow tasks states-for-dag-run beauty_pipeline_dag <run_id>
```

Or trigger it from the UI at `http://localhost:8082`. See
[Verification Results](#verification-results) for a real completed run's
task states.

## Kafka

`producer/producer.py` generates realistic, conditionally-shaped events
(`skin_analysis`, `product_view`, `recommendation_feedback` each populate
different fields) and Avro-serializes them against Schema Registry.
`consumer/consumer.py` deserializes, applies an additional Pydantic
business-rule pass beyond Avro's structural validation (e.g. a
`skin_analysis` event must have both `skin_type` and `concern`), and writes
valid events to `data/raw/events_raw.jsonl` — anything failing validation
goes to `data/raw/events_dead_letter.jsonl` instead, with the specific
violation logged.

```bash
python -m producer.producer --count 200 --interval 0.02
python -m consumer.consumer --max-messages 200 --timeout 10
```

## Delta Lakehouse

```bash
python -m lakehouse.bronze.bronze_layer   # raw append, schema-enforced
python -m lakehouse.silver.silver_layer   # dedupe + real Delta MERGE on event_id
python -m lakehouse.gold.gold_layer       # 3 aggregated analytics tables
```

```mermaid
flowchart LR
    RAW[events_raw.jsonl] -->|append, ingestion metadata added| BR[(Bronze Delta Table)]
    BR -->|dedupe by event_id, required-field filter, cast types, fill defaults| CLEAN[Cleaned batch]
    CLEAN -->|DeltaTable.merge on event_id<br/>whenMatchedUpdateAll / whenNotMatchedInsertAll| SV[(Silver Delta Table)]
    SV --> AGG1[groupBy concern]
    SV --> AGG2[groupBy product_id]
    SV --> AGG3[groupBy user_id]
    AGG1 --> G1[(gold_skin_concern_stats)]
    AGG2 --> G2[(gold_product_recommendation_stats)]
    AGG3 --> G3[(gold_user_activity)]
```

Inspect any table directly:

```python
from lakehouse.spark_session import get_spark_session, delta_path
spark = get_spark_session()
spark.read.format("delta").load(delta_path("gold", "gold_skin_concern_stats")).show()
```

Schema enforcement is the default (`silver_layer.run()` will error on an
unexpected column); `silver_layer.evolve_schema_add_column()` demonstrates
**controlled** schema evolution as a separate, explicit operation.

## RAG Pipeline

```bash
python -m rag.app --build
python -m rag.app --query "what ingredients help with acne"
```

```mermaid
flowchart LR
    Docs[Markdown Knowledge Docs] --> Chunk[Recursive Chunking]
    Chunk --> Emb[Sentence-Transformer Embeddings]
    Emb --> FAISS[(FAISS Vector Index)]
    Chunk --> BM25[(BM25 Keyword Index)]
    Query[User Query] --> VSearch[Vector Search]
    Query --> KSearch[Keyword Search]
    FAISS --> VSearch
    BM25 --> KSearch
    VSearch --> RRF[Reciprocal Rank Fusion]
    KSearch --> RRF
    RRF --> Rerank[Cross-Encoder Reranking]
    Rerank --> Ctx[Final Context]
```

The knowledge base is 6 hand-written Markdown files in `data/documents/`
(skincare guides, ingredient info, product descriptions). `rag/app.py`'s
`generate_answer()` is a deliberate extractive stand-in for an LLM call — it
returns the top reranked passage rather than a generated answer, so the
pipeline is runnable end-to-end with no external API key.

## Great Expectations

```bash
python -m quality.validations
```

Runs a code-defined expectation suite (`quality/validations.py`) against the
Silver table: column existence for all 9 fields, null checks on required
fields, `event_id` uniqueness, type validation (`event_id: str`,
`feedback_rating: int32` — confirmed via Spark's actual pandas round-trip
type, not assumed), `event_type` value-set validation, and
`feedback_rating` range validation. Exits non-zero if any expectation fails,
which is what `quality_gate` in the Airflow DAG checks.

## OpenLineage

```bash
python -m quality.lineage
```

Emits real `RunEvent`s (START + COMPLETE) for 4 conceptual jobs — chained by
shared dataset names so a lineage backend (e.g. Marquez) could render the
full dependency graph:

```
kafka_ingestion → spark_bronze_to_silver → spark_silver_to_gold → rag_indexing
```

Uses the console transport by default (events print as JSON), so no
external lineage backend is required to see this working. Set
`OPENLINEAGE_URL` to point at a real backend instead.

## Testing

```bash
python -m pytest tests/ -v
```

10 unit tests total: `tests/test_validation.py` (6 — consumer business-rule
validation) and `tests/test_rag_pipeline.py` (4 — ingestion, chunking, BM25,
Reciprocal Rank Fusion). **No automated integration or end-to-end test
suite exists** — the Kafka/Lakehouse/Airflow verification described below
was done via real, manual command execution, not a repeatable pytest suite.

## Verification Results

Everything below was run for real against live services in this exact
repository — not assumed, not inferred from code review. Nothing below is
claimed without having actually seen it happen.

| Component | Status | Real evidence |
|---|---|---|
| Kafka producer/consumer | ✅ Verified live | Real broker (`apache/kafka:3.7.0`) + Schema Registry; 80+ events produced/consumed across multiple sessions, 0 rejected |
| Schema Registry | ✅ Verified live | `curl http://localhost:8081/subjects` → `HTTP 200`; Avro schema registered and used for real serialize/deserialize |
| Bronze layer | ✅ Verified live | Real Delta table; 1,336 rows currently on disk from repeated test runs (both host-run and Airflow-run) |
| Silver layer (Delta MERGE) | ✅ Verified live | Real `DeltaTable.merge()` confirmed deduplicating duplicate `event_id`s correctly (e.g. 130 raw rows → 80 unique on one specific test run) |
| Gold layer | ✅ Verified live | All 3 tables (`gold_skin_concern_stats`, `gold_product_recommendation_stats`, `gold_user_activity`) written with real row counts |
| RAG pipeline | ✅ Verified live | Real FAISS index built (21 chunks from 6 documents); a real query ("salicylic acid for acne") correctly surfaced the matching product and ingredient list after hybrid search + reranking |
| Great Expectations | ✅ Verified live | **18/18 expectations passed** against the real Silver Delta table (both standalone and via the Airflow `quality_gate` task) |
| OpenLineage | ✅ Verified live | Real `RunEvent`s (START/COMPLETE) emitted and printed for all 4 pipeline stages |
| Airflow DAG (full pipeline) | ✅ Verified live | A complete DAG run (`manual__2026-07-16T21:20:34+00:00`) finished with **all 8 tasks in `success` state**, triggered by a single `airflow dags trigger` command — see task-by-task timestamps below |
| Test suite | ✅ Verified live | `10 passed` (pytest, both under Python 3.11 and where applicable Python 3.14) |

**Full 8/8 Airflow task success, one real run:**

| Task | State | Start → End |
|---|---|---|
| produce_events | success | 21:20:43 → 21:20:46 |
| consume_events | success | 21:20:48 → 21:20:59 |
| bronze_layer | success | 21:21:00 → 21:22:01 |
| silver_layer | success | 21:30:05 → 21:32:03 |
| quality_gate | success | 21:32:10 → 21:33:22 |
| gold_layer | success | 21:33:24 → 21:36:32 |
| rag_index | success | 21:33:24 → 21:35:17 |
| emit_lineage | success | 21:36:33 → 21:36:34 |

This run did not succeed on the first attempt — three real bugs (see
[Troubleshooting](#troubleshooting)) were found from actual failure logs and
fixed live before this clean run completed.

## Troubleshooting

Every issue below was actually hit and actually fixed during this project's
own verification — not hypothetical.

### 1. `HADOOP_HOME and hadoop.home.dir are unset` (Windows)
PySpark shells out to Hadoop's Windows helper binaries even for local
filesystem operations. **Fix**: download `winutils.exe` + `hadoop.dll`
(a close Hadoop version, e.g. 3.3.6, is fine) from a trusted mirror, place
them under `<some_path>/bin/`, and set `HADOOP_HOME=<some_path>` plus add
`%HADOOP_HOME%\bin` to `PATH` before running any PySpark script.

### 2. Missing JDK
PySpark/Delta run on the JVM; no JDK was installed. **Fix**: install JDK 17
(this project used Microsoft's OpenJDK 17 build) and set `JAVA_HOME` +
`PATH` before running.

### 3. Arabic-locale JVM breaking Delta commit files
On a machine whose Windows locale is Arabic, the JVM's default locale made
Delta Lake render its zero-padded commit filenames
(`00000000000000000000.json`) using **Arabic-Indic numerals** (`٠١٢...`)
instead of ASCII. Delta's own file-discovery logic then couldn't find its
own just-written commit (it expects ASCII digits), so it **silently retried
forever** — indistinguishable from a hang until diagnosed with a `jstack`
thread dump. **Fix**: force an English/US JVM locale via
`JAVA_TOOL_OPTIONS=-Duser.language=en -Duser.country=US`, set automatically
in `lakehouse/spark_session.py` before the JVM launches — no manual step
needed once this fix is in place.

### 4. Spark memory exhaustion inside Docker (`Cannot allocate memory`)
`SPARK_MASTER_URL=local[*]` spawns one Spark thread per **visible** CPU
core, which starved the Airflow container of memory once run alongside
Kafka, Postgres, and the webserver sharing one Docker Desktop VM memory
pool — a real `Cannot allocate memory` failure reading Parquet footers
under concurrent load. **Fix**: set `SPARK_MASTER_URL=local[2]` for the
containerized environment (already applied in `docker-compose.yml`).

### 5. Airflow container missing all project dependencies
The official `apache/airflow` image has no `pyspark`, `confluent-kafka`,
`delta-spark`, `sentence-transformers`, `faiss-cpu`, `great-expectations`,
or `openlineage-python` installed — triggering the DAG would fail
immediately with `ModuleNotFoundError`. **Fix**: `Dockerfile.airflow` builds
a custom image installing a JDK plus this project's full `requirements.txt`
(with a CPU-only `torch` install done first, since `sentence-transformers`
otherwise pulls in several unnecessary GB of CUDA/GPU libraries even in a
CPU-only container).

### 6. File-relative paths breaking inside the container
`consumer/consumer.py` and `lakehouse/bronze/bronze_layer.py` originally
computed their data paths relative to their own file's location — correct
on a host machine where code and `data/` sit side by side, but wrong inside
the Airflow container, where the code and the `data/` volume are mounted at
unrelated paths (`/opt/airflow/project/...` vs. `/opt/airflow/data`). This
produced a real `PermissionError`/`FileNotFoundError` the first time the DAG
ran. **Fix**: both now resolve their paths through the `DELTA_LAKE_BASE_PATH`
environment variable instead of `__file__`-relative logic (the same fix was
also applied to `rag/ingestion.py` via `RAG_DOCS_PATH`).

### Also seen, not a bug: `DELTA_CONCURRENT_APPEND`
If two DAG runs (e.g. a manual trigger and an auto-scheduled run) execute
concurrently, both may try to write to the same Gold table at once — Delta
Lake correctly rejects the second writer with
`ConcurrentAppendException`. This is expected optimistic-concurrency-control
behavior, not a defect; Airflow's built-in task retries resolve it on their
own.

## Known Limitations

- No live LLM call for the RAG pipeline's final answer — `generate_answer()`
  is a deliberate extractive stand-in (returns the top reranked passage),
  so the pipeline runs without requiring an external API key.
- No dedicated Spark cluster container — Lakehouse jobs run in local mode
  (`local[2]` inside Docker), not a multi-node Spark deployment.
- The Great Expectations suite is defined in Python code
  (`quality/validations.py`), not as a full `DataContext`/Checkpoint YAML
  setup.
- No automated integration or end-to-end test suite — only unit tests are
  automated; full-pipeline verification was done via real, manual command
  execution (documented above).
- Single-broker Kafka (KRaft, no replication) — adequate for local
  development, not production-scale durability.
- No frontend/website — out of scope by design (see
  [Project Overview](#project-overview)).
- Running two DAG instances concurrently (e.g. manual trigger + scheduled
  run) can hit a transient `DELTA_CONCURRENT_APPEND` conflict on Gold
  writes; retried automatically, not prevented at the design level.

## Future Improvements

- Add an automated integration/end-to-end test suite (e.g. a pytest fixture
  that spins up the Docker stack and asserts on final table contents).
- Migrate the Great Expectations suite to a full `DataContext` + Checkpoint
  configuration for richer reporting (Data Docs).
- Wire a real LLM call into `rag/app.py::generate_answer()` for a generated,
  non-extractive answer.
- Add a CI pipeline (GitHub Actions) running the unit test suite on every
  push.
- Point `OPENLINEAGE_URL` at a real Marquez instance for a queryable
  lineage graph instead of console-only output.
- Multi-broker Kafka and/or a dedicated multi-node Spark cluster if this
  ever needs to run at a larger, non-local scale.

## License

MIT — see [LICENSE](LICENSE). See [CONTRIBUTING.md](CONTRIBUTING.md) for how
to run and contribute to this project, and [CHANGELOG.md](CHANGELOG.md) for
the project's history.
