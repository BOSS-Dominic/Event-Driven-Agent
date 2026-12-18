"""Embedding providers for the local runbook RAG.

The default is Chroma's bundled ONNX all-MiniLM-L6-v2 embedding function: it
needs no API key and runs on CPU. Embeddings are computed by this module so the
same vectors can be reused by a Chroma or Qdrant backend later.
"""
from __future__ import annotations

import os
from typing import Protocol


class EmbeddingProvider(Protocol):
    name: str

    def embed_documents(self, texts: list[str]) -> list[list[float]]: ...

    def embed_query(self, text: str) -> list[float]: ...


class ChromaDefaultEmbedding:
    """ONNX all-MiniLM-L6-v2 via Chroma's DefaultEmbeddingFunction."""

    name = "all-MiniLM-L6-v2 (ONNX, Chroma default)"
    dimensions = 384

    def __init__(self) -> None:
        self._function = None

    def _get_function(self):
        if self._function is None:
            from chromadb.utils.embedding_functions import DefaultEmbeddingFunction

            self._function = DefaultEmbeddingFunction()
        return self._function

    def embed_documents(self, texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        vectors = self._get_function()(list(texts))
        return [[float(value) for value in vector] for vector in vectors]

    def embed_query(self, text: str) -> list[float]:
        return self.embed_documents([text])[0]


def get_embedding_provider() -> EmbeddingProvider:
    kind = os.getenv("RAG_EMBEDDING", "chroma-default").lower()
    if kind in {"chroma-default", "chroma", "default", "minilm"}:
        return ChromaDefaultEmbedding()
    raise ValueError(
        f"unsupported RAG_EMBEDDING={kind!r}; supported: chroma-default"
    )
