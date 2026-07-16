"""Tests for the RAG pipeline's non-model-dependent stages (ingestion,
chunking, BM25 keyword search) — kept independent of downloading the
embedding/cross-encoder models so this suite runs fast in CI.
"""

import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parent.parent))

from rag.chunking import chunk_documents  # noqa: E402
from rag.ingestion import load_documents  # noqa: E402
from rag.retrieval import BM25Index, reciprocal_rank_fusion  # noqa: E402


def test_load_documents_finds_sample_corpus():
    docs = load_documents()
    assert len(docs) >= 5
    assert all(doc.text for doc in docs)


def test_chunking_produces_multiple_chunks_per_document():
    docs = load_documents()
    chunks = chunk_documents(docs, chunk_size=200, chunk_overlap=20)
    assert len(chunks) >= len(docs)
    assert all(chunk.text for chunk in chunks)
    assert all(chunk.chunk_id.startswith(chunk.doc_id) for chunk in chunks)


def test_bm25_finds_lexically_matching_chunk():
    docs = load_documents()
    chunks = chunk_documents(docs)
    bm25 = BM25Index(chunks)

    results = bm25.search("salicylic acid", top_k=5)
    assert len(results) > 0
    top_chunk, _ = results[0]
    assert "salicylic" in top_chunk.text.lower()


def test_reciprocal_rank_fusion_prioritizes_items_in_both_lists():
    docs = load_documents()
    chunks = chunk_documents(docs)

    # Build two synthetic ranked lists sharing one chunk to confirm RRF
    # boosts it above items that only appear in a single list.
    shared_chunk = chunks[0]
    only_in_a = chunks[1]
    only_in_b = chunks[2]

    list_a = [(shared_chunk, 0.9), (only_in_a, 0.5)]
    list_b = [(shared_chunk, 0.8), (only_in_b, 0.4)]

    fused = reciprocal_rank_fusion([list_a, list_b])
    fused_ids_in_order = [c.chunk_id for c, _ in fused]

    assert fused_ids_in_order[0] == shared_chunk.chunk_id
