"""Recursive character-based chunking, configurable via env vars."""

from __future__ import annotations

import os
from dataclasses import dataclass

from dotenv import load_dotenv
from langchain_text_splitters import RecursiveCharacterTextSplitter

from rag.ingestion import Document

load_dotenv()

CHUNK_SIZE = int(os.getenv("RAG_CHUNK_SIZE", "500"))
CHUNK_OVERLAP = int(os.getenv("RAG_CHUNK_OVERLAP", "50"))


@dataclass
class Chunk:
    chunk_id: str
    doc_id: str
    source_path: str
    text: str


def chunk_documents(
    documents: list[Document],
    chunk_size: int = CHUNK_SIZE,
    chunk_overlap: int = CHUNK_OVERLAP,
) -> list[Chunk]:
    splitter = RecursiveCharacterTextSplitter(
        chunk_size=chunk_size,
        chunk_overlap=chunk_overlap,
        separators=["\n## ", "\n# ", "\n\n", "\n", ". ", " ", ""],
    )

    chunks: list[Chunk] = []
    for doc in documents:
        pieces = splitter.split_text(doc.text)
        for i, piece in enumerate(pieces):
            chunks.append(
                Chunk(
                    chunk_id=f"{doc.doc_id}::chunk_{i}",
                    doc_id=doc.doc_id,
                    source_path=doc.source_path,
                    text=piece.strip(),
                )
            )
    return chunks


if __name__ == "__main__":
    from rag.ingestion import load_documents

    docs = load_documents()
    chunks = chunk_documents(docs)
    print(f"{len(docs)} documents -> {len(chunks)} chunks")
    for c in chunks[:3]:
        print("---", c.chunk_id, "---")
        print(c.text[:200])
