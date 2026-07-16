"""Document ingestion: loads the beauty knowledge base (Markdown files) from
disk into a list of (doc_id, source_path, text) records for downstream
chunking.
"""

from __future__ import annotations

import glob
import logging
import os
from dataclasses import dataclass

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | rag.ingestion | %(message)s")
logger = logging.getLogger("beauty.rag.ingestion")

_FILE_RELATIVE_DOCS_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "documents"
)
# RAG_DOCS_PATH lets a deployment (e.g. the Airflow container, where the
# rag/ package and the data/ volume are mounted at different, unrelated
# paths) point this at the real documents location instead of assuming
# data/ sits next to the rag/ package on disk.
DEFAULT_DOCS_PATH = os.getenv("RAG_DOCS_PATH", _FILE_RELATIVE_DOCS_PATH)


@dataclass
class Document:
    doc_id: str
    source_path: str
    text: str


def load_documents(docs_path: str = DEFAULT_DOCS_PATH) -> list[Document]:
    """Loads every .md/.txt file under docs_path as one Document."""
    pattern_md = os.path.join(docs_path, "*.md")
    pattern_txt = os.path.join(docs_path, "*.txt")
    file_paths = sorted(glob.glob(pattern_md) + glob.glob(pattern_txt))

    documents: list[Document] = []
    for path in file_paths:
        with open(path, "r", encoding="utf-8") as f:
            text = f.read().strip()
        if not text:
            logger.warning("Skipping empty document: %s", path)
            continue
        doc_id = os.path.splitext(os.path.basename(path))[0]
        documents.append(Document(doc_id=doc_id, source_path=path, text=text))

    logger.info("Loaded %d document(s) from %s", len(documents), docs_path)
    return documents


if __name__ == "__main__":
    for doc in load_documents():
        print(f"{doc.doc_id}: {len(doc.text)} chars")
