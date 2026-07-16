"""Keyword (BM25) search plus hybrid retrieval combining it with the FAISS
vector store via Reciprocal Rank Fusion (RRF).
"""

from __future__ import annotations

import re

from rank_bm25 import BM25Okapi

from rag.chunking import Chunk
from rag.vector_store import VectorStore

_TOKEN_RE = re.compile(r"[a-zA-Z0-9%]+")


def _tokenize(text: str) -> list[str]:
    return _TOKEN_RE.findall(text.lower())


class BM25Index:
    """Keyword search over the same chunk set the vector store indexes."""

    def __init__(self, chunks: list[Chunk]):
        self.chunks = chunks
        self._tokenized_corpus = [_tokenize(c.text) for c in chunks]
        self.bm25 = BM25Okapi(self._tokenized_corpus)

    def search(self, query: str, top_k: int = 5) -> list[tuple[Chunk, float]]:
        scores = self.bm25.get_scores(_tokenize(query))
        ranked = sorted(range(len(scores)), key=lambda i: scores[i], reverse=True)[:top_k]
        return [(self.chunks[i], float(scores[i])) for i in ranked if scores[i] > 0]


def reciprocal_rank_fusion(
    result_lists: list[list[tuple[Chunk, float]]],
    k: int = 60,
) -> list[tuple[Chunk, float]]:
    """Combines multiple ranked result lists into one, scoring each chunk by
    sum(1 / (k + rank)) across every list it appears in — a fusion method
    that doesn't require the input score scales to be comparable (vector
    cosine similarity and BM25 scores are not on the same scale).
    """
    fused_scores: dict[str, float] = {}
    chunk_by_id: dict[str, Chunk] = {}

    for result_list in result_lists:
        for rank, (chunk, _score) in enumerate(result_list):
            chunk_by_id[chunk.chunk_id] = chunk
            fused_scores[chunk.chunk_id] = fused_scores.get(chunk.chunk_id, 0.0) + 1.0 / (k + rank + 1)

    ranked_ids = sorted(fused_scores.keys(), key=lambda cid: fused_scores[cid], reverse=True)
    return [(chunk_by_id[cid], fused_scores[cid]) for cid in ranked_ids]


def hybrid_search(
    query: str,
    vector_store: VectorStore,
    bm25_index: BM25Index,
    top_k: int = 10,
) -> list[tuple[Chunk, float]]:
    vector_results = vector_store.search(query, top_k=top_k)
    keyword_results = bm25_index.search(query, top_k=top_k)
    fused = reciprocal_rank_fusion([vector_results, keyword_results])
    return fused[:top_k]


if __name__ == "__main__":
    from rag.chunking import chunk_documents
    from rag.ingestion import load_documents

    docs = load_documents()
    chunks = chunk_documents(docs)

    store = VectorStore()
    store.build(chunks)
    bm25 = BM25Index(chunks)

    query = "salicylic acid for acne"
    print("--- vector only ---")
    for c, s in store.search(query, top_k=3):
        print(f"[{s:.3f}] {c.chunk_id}")

    print("--- BM25 only ---")
    for c, s in bm25.search(query, top_k=3):
        print(f"[{s:.3f}] {c.chunk_id}")

    print("--- hybrid (RRF) ---")
    for c, s in hybrid_search(query, store, bm25, top_k=3):
        print(f"[{s:.4f}] {c.chunk_id}")
