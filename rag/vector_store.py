"""FAISS-backed vector store for chunk embeddings, with a small JSON sidecar
holding the chunk text/metadata FAISS itself doesn't store.
"""

from __future__ import annotations

import json
import os

import faiss
import numpy as np
from dotenv import load_dotenv

from rag.chunking import Chunk
from rag.embeddings import embed_texts

load_dotenv()

FAISS_INDEX_PATH = os.getenv("FAISS_INDEX_PATH", "./data/rag_index")


class VectorStore:
    """Wraps a FAISS flat inner-product index (cosine similarity, since
    embeddings are L2-normalized) plus the chunk metadata needed to turn a
    result row back into readable text.
    """

    def __init__(self, dimension: int | None = None):
        self.dimension = dimension
        self.index: faiss.Index | None = None
        self.chunks: list[Chunk] = []

    def build(self, chunks: list[Chunk]) -> None:
        texts = [c.text for c in chunks]
        embeddings = embed_texts(texts)
        self.dimension = embeddings.shape[1]
        self.index = faiss.IndexFlatIP(self.dimension)
        self.index.add(embeddings)
        self.chunks = chunks

    def search(self, query: str, top_k: int = 5) -> list[tuple[Chunk, float]]:
        if self.index is None:
            raise RuntimeError("VectorStore.build() (or .load()) must be called before search().")
        query_vec = embed_texts([query])
        scores, indices = self.index.search(query_vec, top_k)
        results = []
        for score, idx in zip(scores[0], indices[0]):
            if idx == -1:
                continue
            results.append((self.chunks[idx], float(score)))
        return results

    def save(self, path: str = FAISS_INDEX_PATH) -> None:
        os.makedirs(path, exist_ok=True)
        faiss.write_index(self.index, os.path.join(path, "index.faiss"))
        metadata = [
            {"chunk_id": c.chunk_id, "doc_id": c.doc_id, "source_path": c.source_path, "text": c.text}
            for c in self.chunks
        ]
        with open(os.path.join(path, "metadata.json"), "w", encoding="utf-8") as f:
            json.dump(metadata, f, ensure_ascii=False, indent=2)

    def load(self, path: str = FAISS_INDEX_PATH) -> None:
        self.index = faiss.read_index(os.path.join(path, "index.faiss"))
        with open(os.path.join(path, "metadata.json"), "r", encoding="utf-8") as f:
            metadata = json.load(f)
        self.chunks = [Chunk(**m) for m in metadata]
        self.dimension = self.index.d


if __name__ == "__main__":
    from rag.chunking import chunk_documents
    from rag.ingestion import load_documents

    docs = load_documents()
    chunks = chunk_documents(docs)
    store = VectorStore()
    store.build(chunks)
    store.save()
    print(f"Built and saved FAISS index with {len(chunks)} chunks to {FAISS_INDEX_PATH}")

    results = store.search("what should I use for dry skin", top_k=3)
    for chunk, score in results:
        print(f"[{score:.3f}] {chunk.chunk_id}: {chunk.text[:100]}")
