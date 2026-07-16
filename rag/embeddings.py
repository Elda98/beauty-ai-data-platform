"""Embedding generation using a local HuggingFace sentence-transformers model."""

from __future__ import annotations

import os

import numpy as np
from dotenv import load_dotenv
from sentence_transformers import SentenceTransformer

load_dotenv()

EMBEDDING_MODEL_NAME = os.getenv("EMBEDDING_MODEL_NAME", "sentence-transformers/all-MiniLM-L6-v2")

_model_cache: dict[str, SentenceTransformer] = {}


def get_embedding_model(model_name: str = EMBEDDING_MODEL_NAME) -> SentenceTransformer:
    if model_name not in _model_cache:
        _model_cache[model_name] = SentenceTransformer(model_name)
    return _model_cache[model_name]


def embed_texts(texts: list[str], model_name: str = EMBEDDING_MODEL_NAME) -> np.ndarray:
    """Returns an (n_texts, embedding_dim) float32 array of L2-normalized embeddings."""
    model = get_embedding_model(model_name)
    embeddings = model.encode(
        texts,
        convert_to_numpy=True,
        normalize_embeddings=True,
        show_progress_bar=False,
    )
    return embeddings.astype("float32")


if __name__ == "__main__":
    sample = ["dry skin needs ceramides", "salicylic acid unclogs pores"]
    vectors = embed_texts(sample)
    print(f"Embedded {len(sample)} texts -> shape {vectors.shape}")
