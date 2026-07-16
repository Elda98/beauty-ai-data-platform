"""Cross-encoder reranking of hybrid-search candidates.

A cross-encoder scores (query, passage) pairs jointly (rather than
embedding each independently, as the bi-encoder vector store does), which
is more accurate but too slow to run over the whole corpus — hence it only
reranks the small candidate set hybrid_search already narrowed down.
"""

from __future__ import annotations

import os

from dotenv import load_dotenv
from sentence_transformers import CrossEncoder

from rag.chunking import Chunk

load_dotenv()

CROSS_ENCODER_MODEL_NAME = os.getenv("CROSS_ENCODER_MODEL_NAME", "cross-encoder/ms-marco-MiniLM-L-6-v2")

_cross_encoder_cache: dict[str, CrossEncoder] = {}


def get_cross_encoder(model_name: str = CROSS_ENCODER_MODEL_NAME) -> CrossEncoder:
    if model_name not in _cross_encoder_cache:
        _cross_encoder_cache[model_name] = CrossEncoder(model_name)
    return _cross_encoder_cache[model_name]


def rerank(
    query: str,
    candidates: list[tuple[Chunk, float]],
    top_k: int = 5,
    model_name: str = CROSS_ENCODER_MODEL_NAME,
) -> list[tuple[Chunk, float]]:
    if not candidates:
        return []

    cross_encoder = get_cross_encoder(model_name)
    pairs = [[query, chunk.text] for chunk, _ in candidates]
    scores = cross_encoder.predict(pairs)

    reranked = sorted(
        zip([c for c, _ in candidates], scores),
        key=lambda x: x[1],
        reverse=True,
    )
    return [(chunk, float(score)) for chunk, score in reranked[:top_k]]


if __name__ == "__main__":
    from rag.chunking import chunk_documents
    from rag.ingestion import load_documents
    from rag.retrieval import BM25Index, hybrid_search
    from rag.vector_store import VectorStore

    docs = load_documents()
    chunks = chunk_documents(docs)
    store = VectorStore()
    store.build(chunks)
    bm25 = BM25Index(chunks)

    query = "salicylic acid for acne"
    candidates = hybrid_search(query, store, bm25, top_k=10)
    reranked = rerank(query, candidates, top_k=3)

    print("--- after cross-encoder reranking ---")
    for chunk, score in reranked:
        print(f"[{score:.3f}] {chunk.chunk_id}: {chunk.text[:100]}")
