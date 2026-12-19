"""Tests for the Qdrant vector-store backend (no server, no ONNX model).

The Qdrant store is exercised against qdrant-client's embedded local mode with a
tiny deterministic hash embedding, so these tests run fast and offline while
still using the real Qdrant client, payload filters and cosine scoring. The
live-server parity checks are in ``test_rag_qdrant_integration.py``.
"""
from __future__ import annotations

import hashlib
import math
import uuid

import pytest

from edap.rag.chunking import Chunk
from edap.rag.paths import backend_name, persist_dir
from edap.rag.qdrant_store import QdrantVectorStore, point_id_for_chunk
from edap.rag.store import create_store

DIM = 32


class HashEmbedding:
    """Deterministic token-hash embedding: shared words => higher cosine."""

    name = "test-hash-embedding"
    dimensions = DIM

    def embed_documents(self, texts: list[str]) -> list[list[float]]:
        return [self._embed(text) for text in texts]

    def embed_query(self, text: str) -> list[float]:
        return self._embed(text)

    @staticmethod
    def _embed(text: str) -> list[float]:
        vector = [0.0] * DIM
        for token in text.lower().split():
            digest = hashlib.sha1(token.encode("utf-8")).digest()
            vector[int.from_bytes(digest[:2], "big") % DIM] += 1.0
        norm = math.sqrt(sum(value * value for value in vector)) or 1.0
        return [value / norm for value in vector]


def _chunk(chunk_id: str, text: str, *, source: str, section: str, category: str) -> Chunk:
    return Chunk(
        chunk_id=chunk_id,
        source=source,
        title="Runbook",
        section=section,
        section_path=f"Runbook > {section}",
        category=category,
        chunk_index=0,
        text=text,
    )


CHUNKS = [
    _chunk(
        "a1b2c3d4e5f60718",
        "pod pending insufficient cpu scheduler cannot place",
        source="runbooks/kubernetes/pod-pending.md",
        section="Variant A: Insufficient CPU",
        category="kubernetes",
    ),
    _chunk(
        "b1c2d3e4f5061728",
        "crashloopbackoff bad command exits immediately restarts",
        source="runbooks/kubernetes/crashloopbackoff.md",
        section="Variant A: bad command",
        category="kubernetes",
    ),
    _chunk(
        "c1d2e3f405162738",
        "ttft kv cache gpu cache usage preemption vllm",
        source="runbooks/vllm/ttft-degradation.md",
        section="Variant B: KV cache pressure",
        category="vllm",
    ),
]


@pytest.fixture()
def store(tmp_path):
    qdrant_path = tmp_path / "qdrant-local"
    artifacts = tmp_path / "artifacts"
    qdrant_store = QdrantVectorStore(
        persist_dir=artifacts,
        collection="edap_test",
        embedding=HashEmbedding(),
        path=qdrant_path,
    )
    yield qdrant_store
    # Release the embedded local-mode storage lock on Windows.
    qdrant_store._client.close()


def test_point_ids_are_deterministic_uuids():
    first = point_id_for_chunk("a1b2c3d4e5f60718")
    second = point_id_for_chunk("a1b2c3d4e5f60718")
    other = point_id_for_chunk("ffffffffffffffff")
    assert first == second
    assert first != other
    # Qdrant only accepts UUIDs or integers as point ids.
    assert uuid.UUID(first).version == 5


def test_index_count_search_and_citation_shape(store):
    assert store.count() == 0
    assert store.search("pod pending") == []

    assert store.index(CHUNKS) == 3
    assert store.count() == 3
    assert (store.persist_dir).is_dir()

    results = store.search("pod pending insufficient cpu", top_k=2)
    assert results
    top = results[0]
    assert top.source == "runbooks/kubernetes/pod-pending.md"
    assert top.section == "Variant A: Insufficient CPU"
    assert top.citation == "runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU"
    assert top.category == "kubernetes"
    assert top.text == CHUNKS[0].text
    assert top.chunk_id == CHUNKS[0].chunk_id
    assert isinstance(top.score, float)
    assert math.isfinite(top.score)
    # Search is clamped to the collection size.
    assert len(results) == 2


def test_reindex_is_idempotent(store):
    store.index(CHUNKS)
    store.index(CHUNKS)
    assert store.count() == 3
    assert store.index([]) == 0
    assert store.count() == 3


def test_category_filter_returns_only_that_category(store):
    store.index(CHUNKS)
    results = store.search("ttft kv cache", top_k=3, category="vllm")
    assert results
    assert all(result.category == "vllm" for result in results)
    assert all(result.citation.startswith("runbooks/vllm/") for result in results)
    # The filter restricts the candidate set (scores may be low), exactly like
    # Chroma's `where` filter: non-empty but only the requested category.
    kubernetes = store.search("ttft kv cache", top_k=3, category="kubernetes")
    assert kubernetes
    assert all(result.category == "kubernetes" for result in kubernetes)
    assert store.search("ttft kv cache", top_k=3, category="no-such-category") == []


def test_reset_empties_collection_and_allows_rebuild(store):
    store.index(CHUNKS)
    assert store.count() == 3
    store.reset()
    assert store.count() == 0
    assert store.search("pod pending") == []
    store.index(CHUNKS[:1])
    assert store.count() == 1
    store.reset()  # reset on an already-deleted collection is a no-op
    store.reset()
    assert store.count() == 0


def test_blank_query_returns_no_results(store):
    store.index(CHUNKS)
    assert store.search("   ") == []
    assert store.search("", top_k=5) == []


def test_create_store_selects_qdrant_and_rejects_unknown(tmp_path, monkeypatch):
    monkeypatch.setenv("RAG_VECTOR_STORE", "qdrant")
    monkeypatch.setenv("RAG_QDRANT_PATH", str(tmp_path / "embedded"))
    created = create_store(
        persist_dir=tmp_path / "artifacts",
        collection="edap_selected",
        embedding=HashEmbedding(),
    )
    assert isinstance(created, QdrantVectorStore)
    assert created.collection == "edap_selected"
    assert created.backend == "qdrant"
    assert created.index(CHUNKS) == 3
    assert created.count() == 3

    with pytest.raises(ValueError, match="supported: chroma, qdrant"):
        create_store(backend="pinecone", embedding=HashEmbedding())


def test_default_backend_remains_chroma(monkeypatch):
    monkeypatch.delenv("RAG_VECTOR_STORE", raising=False)
    assert backend_name() == "chroma"


def test_qdrant_artifacts_never_overwrite_legacy_chroma_default(monkeypatch):
    # The repo .env pins RAG_PERSIST_DIR=.edap/rag/chroma; switching the backend
    # to qdrant must move the manifest/chunks artifacts to .edap/rag/qdrant.
    monkeypatch.setenv("RAG_VECTOR_STORE", "qdrant")
    monkeypatch.setenv("RAG_PERSIST_DIR", ".edap/rag/chroma")
    qdrant_artifacts = persist_dir()
    assert qdrant_artifacts.name == "qdrant"
    assert qdrant_artifacts.parent.name == "rag"

    monkeypatch.setenv("RAG_VECTOR_STORE", "chroma")
    assert persist_dir().name == "chroma"

    # An explicitly customised directory is respected.
    monkeypatch.setenv("RAG_VECTOR_STORE", "qdrant")
    monkeypatch.setenv("RAG_PERSIST_DIR", str(qdrant_artifacts.parent / "custom"))
    assert persist_dir().name == "custom"
