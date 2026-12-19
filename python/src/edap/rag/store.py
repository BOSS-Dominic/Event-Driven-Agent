"""Vector store backends for the runbook RAG.

Chroma is the default (persistent local client); Qdrant is opt-in through
``RAG_VECTOR_STORE=qdrant`` (see :mod:`edap.rag.qdrant_store`). The interface is
deliberately small so both backends share chunking, ingestion and the MCP tool.
"""
from __future__ import annotations

import contextlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from edap.rag.chunking import Chunk, embedding_text
from edap.rag.embeddings import EmbeddingProvider, get_embedding_provider
from edap.rag.paths import backend_name, collection_name
from edap.rag.paths import persist_dir as default_persist_dir


@dataclass(frozen=True)
class SearchResult:
    chunk_id: str
    source: str
    title: str
    section: str
    section_path: str
    category: str
    text: str
    score: float
    # Hybrid-retrieval components (None for the dense-only default). With hybrid
    # retrieval ``score`` is the fused rank score; these expose the raw cosine
    # and BM25 scores plus the 1-based candidate ranks for gating and tracing.
    dense_score: float | None = None
    bm25_score: float | None = None
    dense_rank: int | None = None
    bm25_rank: int | None = None

    @property
    def citation(self) -> str:
        return f"{self.source}#{self.section}"

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "chunk_id": self.chunk_id,
            "source": self.source,
            "title": self.title,
            "section": self.section,
            "section_path": self.section_path,
            "category": self.category,
            "text": self.text,
            "score": round(self.score, 4),
            "citation": self.citation,
        }
        if self.bm25_score is not None or self.dense_score is not None:
            payload["dense_score"] = (
                None if self.dense_score is None else round(self.dense_score, 6)
            )
            payload["bm25_score"] = (
                None if self.bm25_score is None else round(self.bm25_score, 6)
            )
            payload["dense_rank"] = self.dense_rank
            payload["bm25_rank"] = self.bm25_rank
        return payload


class VectorStore(Protocol):
    persist_dir: Path
    collection: str

    def count(self) -> int: ...

    def index(self, chunks: list[Chunk]) -> int: ...

    def search(
        self, query: str, top_k: int = 5, category: str | None = None
    ) -> list[SearchResult]: ...

    def reset(self) -> None: ...


class ChromaVectorStore:
    """Persistent Chroma collection with externally computed embeddings."""

    backend = "chroma"

    def __init__(
        self,
        persist_dir: str | Path | None = None,
        collection: str | None = None,
        embedding: EmbeddingProvider | None = None,
    ) -> None:
        import chromadb

        self.persist_dir = Path(persist_dir) if persist_dir else default_persist_dir()
        self.persist_dir.mkdir(parents=True, exist_ok=True)
        self.collection = collection or collection_name()
        self.embedding = embedding or get_embedding_provider()
        self._client = chromadb.PersistentClient(path=str(self.persist_dir))
        self._collection = self._open_collection()

    def _open_collection(self):
        return self._client.get_or_create_collection(
            name=self.collection,
            metadata={"hnsw:space": "cosine"},
        )

    def reset(self) -> None:
        with contextlib.suppress(Exception):
            self._client.delete_collection(self.collection)
        self._collection = self._open_collection()

    def count(self) -> int:
        return int(self._collection.count())

    def index(self, chunks: list[Chunk]) -> int:
        if not chunks:
            return 0
        embeddings = self.embedding.embed_documents([embedding_text(c) for c in chunks])
        self._collection.upsert(
            ids=[c.chunk_id for c in chunks],
            documents=[c.text for c in chunks],
            metadatas=[
                {
                    "source": c.source,
                    "title": c.title,
                    "section": c.section,
                    "section_path": c.section_path,
                    "category": c.category,
                    "chunk_index": c.chunk_index,
                }
                for c in chunks
            ],
            embeddings=embeddings,
        )
        return len(chunks)

    def search(
        self, query: str, top_k: int = 5, category: str | None = None
    ) -> list[SearchResult]:
        query = query.strip()
        if not query:
            return []
        total = self.count()
        if total == 0:
            return []
        top_k = max(1, min(int(top_k), total, 20))
        kwargs: dict[str, Any] = {
            "query_embeddings": [self.embedding.embed_query(query)],
            "n_results": top_k,
            "include": ["documents", "metadatas", "distances"],
        }
        if category:
            kwargs["where"] = {"category": category}
        raw = self._collection.query(**kwargs)
        ids = (raw.get("ids") or [[]])[0]
        documents = (raw.get("documents") or [[]])[0]
        metadatas = (raw.get("metadatas") or [[]])[0]
        distances = (raw.get("distances") or [[]])[0]
        results: list[SearchResult] = []
        for index, chunk_id in enumerate(ids):
            metadata = metadatas[index] or {}
            distance = float(distances[index]) if index < len(distances) else 1.0
            results.append(
                SearchResult(
                    chunk_id=chunk_id,
                    source=str(metadata.get("source", "")),
                    title=str(metadata.get("title", "")),
                    section=str(metadata.get("section", "")),
                    section_path=str(metadata.get("section_path", "")),
                    category=str(metadata.get("category", "")),
                    text=str(documents[index]) if index < len(documents) else "",
                    score=1.0 - distance,
                )
            )
        return results


def create_store(
    backend: str | None = None,
    persist_dir: str | Path | None = None,
    collection: str | None = None,
    embedding: EmbeddingProvider | None = None,
    qdrant_url: str | None = None,
    qdrant_path: str | Path | None = None,
    hybrid: bool | None = None,
    hybrid_config: Any | None = None,
) -> VectorStore:
    """Create the vector store selected by ``RAG_VECTOR_STORE`` (default chroma).

    ``hybrid``/``hybrid_config`` opt into the BM25+dense fusion wrapper
    (:class:`edap.rag.hybrid.HybridVectorStore`). When ``hybrid`` is ``None`` the
    ``RAG_HYBRID`` environment variable decides; the default is dense-only, so
    existing callers/tests and the response contract are unchanged.
    """
    selected = (backend or backend_name()).lower()
    store: Any
    if selected == "chroma":
        store = ChromaVectorStore(
            persist_dir=persist_dir,
            collection=collection,
            embedding=embedding,
        )
    elif selected == "qdrant":
        # Imported lazily so a Chroma-only install does not need qdrant-client.
        from edap.rag.qdrant_store import QdrantVectorStore

        store = QdrantVectorStore(
            persist_dir=persist_dir,
            collection=collection,
            embedding=embedding,
            url=qdrant_url,
            path=qdrant_path,
        )
    else:
        raise ValueError(
            f"unsupported RAG_VECTOR_STORE={selected!r}; supported: chroma, qdrant"
        )

    # Hybrid wrapper is imported lazily: it imports SearchResult from this
    # module, so a top-level import would be circular.
    from edap.rag.hybrid import HybridConfig, HybridVectorStore

    if hybrid is None:
        config = hybrid_config or HybridConfig.from_env()
    else:
        config = hybrid_config or HybridConfig.from_env(enabled=hybrid)
        if hybrid_config is None and not hybrid:
            config = HybridConfig(
                enabled=False,
                fusion=config.fusion,
                rrf_k=config.rrf_k,
                dense_weight=config.dense_weight,
                bm25_weight=config.bm25_weight,
                pool=config.pool,
            )
    if config.enabled:
        return HybridVectorStore(store, config=config)
    return store
