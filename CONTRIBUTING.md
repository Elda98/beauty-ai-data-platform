# Contributing

## Running the project locally

1. Follow [README.md](README.md#installation) to set up Python 3.11, a
   virtual environment, and `requirements.txt`.
2. Install a JDK 17 and (on Windows) `winutils.exe`/`hadoop.dll` — see
   [Prerequisites](README.md#prerequisites) and
   [Troubleshooting](README.md#troubleshooting).
3. Copy `.env.example` to `.env` and adjust if needed.
4. Bring up Kafka + Schema Registry: `docker compose up -d kafka schema-registry`.
5. Run the pipeline stages manually (producer → consumer → bronze → silver →
   gold → quality → lineage → RAG) as documented in
   [Running the Project](README.md#running-the-project), or bring up the
   full Docker stack and trigger the Airflow DAG.

## Running the tests

```bash
python -m pytest tests/ -v
```

## Making changes

- Keep each module's responsibility narrow — `producer/`, `consumer/`,
  `lakehouse/{bronze,silver,gold}/`, `rag/`, `quality/` are intentionally
  separate so each Kafka/Delta/RAG/quality concern stays independently
  testable.
- If you change a file path assumption (env var defaults, `DELTA_LAKE_BASE_PATH`,
  `RAG_DOCS_PATH`, `FAISS_INDEX_PATH`), verify it under **both** a plain host
  run and inside the Airflow container — this project has hit real bugs from
  code and data being mounted at different paths in Docker versus sitting
  side by side on a host filesystem (see
  [Troubleshooting](README.md#troubleshooting), item 6).
- Add or update a unit test for any change to `consumer/validation.py` or the
  `rag/` retrieval pipeline.
- Re-run `python -m quality.validations` after any change to the Silver
  schema — the Great Expectations suite will catch a real regression.

## Reporting issues

Include: the exact command run, the full traceback (not just the last
line), and whether it happened on a host run or inside Docker/Airflow — the
two environments have already surfaced different real bugs in this project.
