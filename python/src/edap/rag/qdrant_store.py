"""Qdrant vector-store backend for the runbook RAG.

Selected with ``RAG_VECTOR_STORE=qdrant``. Chroma remains the default; this
module is imported lazily by :func:`edap.rag.store.create_store` so a Chroma-only
install never touches ``qdrant-client``.

The vectors are computed by :mod:`edap.rag.embeddings` (the same ONNX
all-MiniLM-L6-v2 model as the Chroma backend), so Chroma and Qdrant receive
identical vectors and cosine scores. Each point keeps the deterministic chunk id
in its payload (Qdrant point ids must be UUIDs or integers) and the search
result maps back to the same :class:`~edap.rag.store.SearchResult` shape.
"""
from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any

from qdrant_client import QdrantClient
from qdrant_client import models as qmodels

from edap.rag.chunking import Chunk, embedding_text
from edap.rag.embeddings import EmbeddingProvider, get_embedding_provider
from edap.rag.paths import (
    collection_name,
    qdrant_api_key,
    qdrant_path,
    qdrant_timeout,
    qdrant_url,
)
from edap.rag.paths import persist_dir as default_persist_dir
from edap.rag.store import SearchResult

# Namespace for deriving a stable UUID point id from the deterministic chunk id.
_POINT_NAMESPACE = uuid.UUID("6f1c3f3e-2f43-5a55-9d7f-6a3c1b2d4e5f")


def point_id_for_chunk(chunk_id: str) -> str:
    """Map an arbitrary deterministic chunk id to a Qdrant-valid UUID point id."""
    return str(uuid.uuid5(_POINT_NAMESPACE, f"edap-rag:{chunk_id}"))


class QdrantVectorStore:
    """Qdrant collection with externally computed (ONNX) embeddings.

    ``client`` injection is for tests; ``path`` enables qdrant-client's embedded
    local mode (no server). Otherwise the store talks to ``RAG_QDRANT_URL``
    (default ``http://127.0.0.1:6333``) with an optional ``RAG_QDRANT_API_KEY``.
    """

    backend = "qdrant"

    def __init__(
        self,
        persist_dir: str | Path | None = None,
        collection: str | None = None,
        embedding: EmbeddingProvider | None = None,
        url: str | None = None,
        api_key: str | None = None,
        path: str | Path | None = None,
        timeout: float | None = None,
        client: Any | None = None,
    ) -> None:
        self.persist_dir = Path(persist_dir) if persist_dir else default_persist_dir()
        self.persist_dir.mkdir(parents=True, exist_ok=True)
        self.collection = collection or collection_name()
        self.embedding = embedding or get_embedding_provider()
        self.url = (url or qdrant_url()).rstrip("/")
        self.api_key = api_key if api_key is not None else qdrant_api_key()
        self.path = str(path) if path else qdrant_path()
        self.timeout = timeout if timeout is not None else qdrant_timeout()
        if client is not None:
            self._client = client
        elif self.path:
            self._client = QdrantClient(path=self.path)
        else:
            self._client = QdrantClient(
                url=self.url,
                api_key=self.api_key or None,
                timeout=self.timeout,
            )

    # -- helpers ---------------------------------------------------------
    def _collection_exists(self) -> bool:
        return bool(self._client.collection_exists(self.collection))

    def _ensure_collection(self, dimensions: int) -> None:
        if self._collection_exists():
            return
        self._client.create_collection(
            collection_name=self.collection,
            vectors_config=qmodels.VectorParams(
                size=int(dimensions), distance=qmodels.Distance.COSINE
            ),
        )

    # -- VectorStore protocol -------------------------------------------
    def reset(self) -> None:
        if self._collection_exists():
            self._client.delete_collection(self.collection)

    def count(self) -> int:
        if not self._collection_exists():
            return 0
        result = self._client.count(collection_name=self.collection, exact=True)
        return int(result.count)

    def index(self, chunks: list[Chunk]) -> int:
        if not chunks:
            return 0
        vectors = self.embedding.embed_documents([embedding_text(c) for c in chunks])
        if not vectors:
            return 0
        self._ensure_collection(len(vectors[0]))
        points = [
            qmodels.PointStruct(
                id=point_id_for_chunk(chunk.chunk_id),
                vector=vector,
                payload={
                    "chunk_id": chunk.chunk_id,
                    "source": chunk.source,
                    "title": chunk.title,
                    "section": chunk.section,
                    "section_path": chunk.section_path,
                    "category": chunk.category,
                    "chunk_index": chunk.chunk_index,
                    "text": chunk.text,
                },
            )
            for chunk, vector in zip(chunks, vectors)
        ]
        # ``wait=True`` makes the upsert visible to the next search (and to the
        # parity checks) as soon as ingest returns.
        self._client.upsert(
            collection_name=self.collection, points=points, wait=True
        )
        return len(points)

    def search(
        self, query: str, top_k: int = 5, category: str | None = None
    ) -> list[SearchResult]:
        query = query.strip()
        if not query:
            return []
        if not self._collection_exists():
            return []
        total = self.count()
        if total == 0:
            return []
        top_k = max(1, min(int(top_k), total, 20))
        query_filter = None
        if category:
            query_filter = qmodels.Filter(
                must=[
                    qmodels.FieldCondition(
                        key="category",
                        match=qmodels.MatchValue(value=category),
                    )
                ]
            )
        response = self._client.query_points(
            collection_name=self.collection,
            query=self.embedding.embed_query(query),
            limit=top_k,
            query_filter=query_filter,
            with_payload=True,
            with_vectors=False,
        )
        results: list[SearchResult] = []
        for point in response.points:
            payload = point.payload or {}
            results.append(
                SearchResult(
                    chunk_id=str(payload.get("chunk_id", point.id)),
                    source=str(payload.get("source", "")),
                    title=str(payload.get("title", "")),
                    section=str(payload.get("section", "")),
                    section_path=str(payload.get("section_path", "")),
                    category=str(payload.get("category", "")),
                    text=str(payload.get("text", "")),
                    score=float(point.score),
                )
            )
        return results


__all__ = ["QdrantVectorStore", "point_id_for_chunk"]
