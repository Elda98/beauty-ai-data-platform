"""Orchestrates the full RAG pipeline end-to-end:

    documents -> chunking -> embeddings -> FAISS + BM25 index
    -> hybrid retrieval (RRF) -> cross-encoder reranking -> final context

No LLM call is wired in here — assembling the final, reranked context is
the deliverable this module owns. `generate_answer()` is an explicit, small
extractive stand-in so the pipeline is runnable end-to-end without an
external API key; swapping it for a real LLM call means passing the same
`context` string as the prompt's grounding material.

Usage:
    python -m rag.app --build            # (re)build the index from data/documents
    python -m rag.app --query "..."       # ask a question against the built index
"""

from __future__ import annotations

import argparse
import logging
import os

from rag.chunking import Chunk, chunk_documents
from rag.ingestion import load_documents
from rag.reranking import rerank
from rag.retrieval import BM25Index, hybrid_search
from rag.vector_store import FAISS_INDEX_PATH, VectorStore

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | rag.app | %(message)s")
logger = logging.getLogger("beauty.rag.app")


class RAGPipeline:
    def __init__(self):
        self.vector_store = VectorStore()
        self.bm25_index: BM25Index | None = None
        self.chunks: list[Chunk] = []

    def build(self) -> None:
        docs = load_documents()
        self.chunks = chunk_documents(docs)
        self.vector_store.build(self.chunks)
        self.bm25_index = BM25Index(self.chunks)
        self.vector_store.save()
        logger.info("Index built: %d documents -> %d chunks", len(docs), len(self.chunks))

    def load(self) -> None:
        self.vector_store.load()
        self.chunks = self.vector_store.chunks
        self.bm25_index = BM25Index(self.chunks)
        logger.info("Index loaded from %s (%d chunks)", FAISS_INDEX_PATH, len(self.chunks))

    def retrieve(self, question: str, hybrid_k: int = 10, final_k: int = 3):
        if self.bm25_index is None:
            raise RuntimeError("Call build() or load() before retrieve().")
        candidates = hybrid_search(question, self.vector_store, self.bm25_index, top_k=hybrid_k)
        return rerank(question, candidates, top_k=final_k)

    def query(self, question: str, hybrid_k: int = 10, final_k: int = 3) -> dict:
        reranked = self.retrieve(question, hybrid_k=hybrid_k, final_k=final_k)
        context = "\n\n---\n\n".join(chunk.text for chunk, _ in reranked)
        return {
            "question": question,
            "context": context,
            "sources": [
                {"chunk_id": chunk.chunk_id, "doc_id": chunk.doc_id, "score": score}
                for chunk, score in reranked
            ],
            "answer": generate_answer(context, question),
        }


def generate_answer(context: str, question: str) -> str:
    """Extractive stand-in for an LLM call: returns the top context passage
    verbatim, framed as an answer. Replace this function's body with a real
    LLM call (passing `context` as grounding + `question` as the user turn)
    to get a generated, non-extractive answer.
    """
    top_passage = context.split("\n\n---\n\n")[0].strip()
    return f"Based on the retrieved beauty knowledge base:\n\n{top_passage}"


def main() -> None:
    parser = argparse.ArgumentParser(description="Beauty knowledge RAG pipeline.")
    parser.add_argument("--build", action="store_true", help="(Re)build the FAISS index from data/documents.")
    parser.add_argument("--query", type=str, default=None, help="Ask a question against the built index.")
    args = parser.parse_args()

    pipeline = RAGPipeline()

    if args.build:
        pipeline.build()

    if args.query:
        if not args.build:
            if not os.path.exists(os.path.join(FAISS_INDEX_PATH, "index.faiss")):
                logger.info("No existing index found — building one first.")
                pipeline.build()
            else:
                pipeline.load()
        result = pipeline.query(args.query)
        print(f"\nQuestion: {result['question']}\n")
        print("Sources:")
        for s in result["sources"]:
            print(f"  - {s['chunk_id']} (score={s['score']:.3f})")
        print(f"\nAnswer:\n{result['answer']}\n")


if __name__ == "__main__":
    main()
