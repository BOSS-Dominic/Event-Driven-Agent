"""Tests for pure-Python BM25, RRF/weighted fusion and dense fallback."""
from __future__ import annotations

import json
import math
from pathlib import Path

import pytest

from edap.rag.chunking import Chunk
from edap.rag.health import chunk_ids_digest
from edap.rag.hybrid import (
    BM25Index,
    HybridConfig,
    HybridVectorStore,
    load_chunks_file,
    tokenize,
)
from edap.rag.store import ChromaVectorStore, SearchResult, create_store

DIM = 16


class HashEmbedding:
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
            digest = token.encode("utf-8")
            vector[sum(digest) % DIM] += 1.0
        norm = math.sqrt(sum(value * value for value in vector)) or 1.0
        return [value / norm for value in vector]


def _chunk(
    chunk_id: str,
    text: str,
    *,
    source: str,
    section: str,
    category: str,
) -> Chunk:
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
        "a1",
        "pod pending insufficient cpu scheduler cannot place",
        source="runbooks/kubernetes/pod-pending.md",
        section="Variant A: Insufficient CPU",
        category="kubernetes",
    ),
    _chunk(
        "b1",
        "crashloop backoff bad command exits immediately",
        source="runbooks/kubernetes/crashloopbackoff.md",
        section="Variant A: bad command",
        category="kubernetes",
    ),
    _chunk(
        "c1",
        "pod pending node selector taint mismatch",
        source="runbooks/kubernetes/pod-pending.md",
        section="Variant B: nodeSelector / taint mismatch",
        category="kubernetes",
    ),
    _chunk(
        "d1",
        "ttft kv cache gpu cache usage preemption vllm",
        source="runbooks/vllm/ttft-degradation.md",
        section="Variant B: KV cache pressure",
        category="vllm",
    ),
]


class FakeDenseStore:
    """Dense-store stand-in returning a fixed ranked list (no embedding)."""

    backend = "fake"
    retrieval_mode = None

    def __init__(
        self,
        persist_dir: Path,
        chunks: list[Chunk],
        dense_order: list[str],
        scores: dict[str, float],
        count_override: int | None = None,
    ) -> None:
        self.persist_dir = Path(persist_dir)
        self.collection = "test"
        self.embedding = None
        self.chunks = chunks
        self.dense_order = dense_order
        self.scores = scores
        self.count_override = count_override
        self.calls: list[dict[str, object]] = []
        self._by_id = {chunk.chunk_id: chunk for chunk in chunks}

    def count(self) -> int:
        return self.count_override if self.count_override is not None else len(self.chunks)

    def reset(self) -> None:
        pass

    def index(self, chunks: list[Chunk]) -> int:
        self.chunks = list(chunks)
        self._by_id = {chunk.chunk_id: chunk for chunk in chunks}
        return len(chunks)

    def search(self, query: str, top_k: int = 5, category: str | None = None) -> list[SearchResult]:
        self.calls.append({"query": query, "top_k": top_k, "category": category})
        rows: list[SearchResult] = []
        for chunk_id in self.dense_order:
            chunk = self._by_id.get(chunk_id)
            if chunk is None or chunk_id not in self.scores:
                continue
            if category and chunk.category != category:
                continue
            rows.append(
                SearchResult(
                    chunk_id=chunk.chunk_id,
                    source=chunk.source,
                    title=chunk.title,
                    section=chunk.section,
                    section_path=chunk.section_path,
                    category=chunk.category,
                    text=chunk.text,
                    score=self.scores[chunk_id],
                )
            )
        return rows[:top_k]


def _write_artifacts(
    persist: Path, chunks: list[Chunk], digest: str | None = None
) -> None:
    persist.mkdir(parents=True, exist_ok=True)
    with (persist / "chunks.jsonl").open("w", encoding="utf-8") as handle:
        for chunk in chunks:
            handle.write(
                json.dumps(
                    {
                        "chunk_id": chunk.chunk_id,
                        "source": chunk.source,
                        "title": chunk.title,
                        "section": chunk.section,
                        "section_path": chunk.section_path,
                        "category": chunk.category,
                        "chunk_index": chunk.chunk_index,
                        "text": chunk.text,
                    },
                    ensure_ascii=False,
                )
                + "\n"
            )
    manifest = {
        "chunk_count": len(chunks),
        "chunk_ids_sha256": digest
        if digest is not None
        else chunk_ids_digest([chunk.chunk_id for chunk in chunks]),
    }
    (persist / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")


def _store(tmp_path: Path, chunks: list[Chunk] = CHUNKS, **kwargs) -> FakeDenseStore:
    persist = tmp_path / "artifacts"
    _write_artifacts(persist, chunks)
    return FakeDenseStore(
        persist,
        chunks,
        ["a1", "b1", "c1", "d1"],
        {"a1": 0.9, "b1": 0.8, "c1": 0.7, "d1": 0.6},
        **kwargs,
    )


def _rrf_config(**overrides) -> HybridConfig:
    values = {
        "enabled": True,
        "fusion": "rrf",
        "rrf_k": 60,
        "dense_weight": 1.0,
        "bm25_weight": 1.0,
        "pool": 20,
    }
    values.update(overrides)
    return HybridConfig(**values)


# -- tokenizer / BM25 ------------------------------------------------------
def test_tokenize_keeps_identifiers_and_drops_stopwords():
    assert tokenize("PlatformAggregatorDLQGrowth") == ["platformaggregatordlqgrowth"]
    assert tokenize("edap_consumer_lag 5xx on the pod") == [
        "edap",
        "consumer",
        "lag",
        "5xx",
        "pod",
    ]
    assert tokenize("the of and") == []


def test_bm25_ranks_lexical_matches_and_filters_category():
    index = BM25Index(CHUNKS)
    results = index.search("pod pending node selector", top_k=5)
    ids = [chunk.chunk_id for chunk, _ in results]
    assert ids[0] == "c1"  # matches pod/pending/node/selector
    assert "a1" in ids
    assert "d1" not in ids and "b1" not in ids
    assert all(score > 0 for _, score in results)

    assert index.search("pod pending node selector", top_k=5, category="vllm") == []
    vllm = index.search("ttft kv cache", top_k=5, category="vllm")
    assert [chunk.chunk_id for chunk, _ in vllm] == ["d1"]
    assert index.search("   ") == []
    assert index.search("the of and") == []


def test_bm25_reads_chunks_jsonl(tmp_path):
    persist = tmp_path / "artifacts"
    _write_artifacts(persist, CHUNKS)
    chunks = load_chunks_file(persist / "chunks.jsonl")
    assert [chunk.chunk_id for chunk in chunks] == ["a1", "b1", "c1", "d1"]
    index = BM25Index.from_chunks_file(persist / "chunks.jsonl")
    assert index.search("ttft kv cache")[0][0].chunk_id == "d1"


# -- hybrid fusion ---------------------------------------------------------
def test_rrf_fuses_dense_and_bm25_components(tmp_path):
    store = _store(tmp_path)
    hybrid = HybridVectorStore(store, config=_rrf_config())
    assert isinstance(hybrid, HybridVectorStore)

    results = hybrid.search("pod pending node selector", top_k=5)
    ids = [result.chunk_id for result in results]
    # BM25: c1 rank 1, a1 rank 2. Dense: a1 1, b1 2, c1 3, d1 4.
    # RRF: a1 = 1/61 + 1/62 > c1 = 1/63 + 1/61 > b1 = 1/62 > d1 = 1/64.
    assert ids == ["a1", "c1", "b1", "d1"]
    by_id = {result.chunk_id: result for result in results}
    assert by_id["a1"].dense_rank == 1 and by_id["a1"].bm25_rank == 2
    assert by_id["a1"].score == pytest.approx(1 / 61 + 1 / 62)
    assert by_id["a1"].dense_score == pytest.approx(0.9)
    assert by_id["a1"].bm25_score > 0
    assert by_id["c1"].dense_rank == 3 and by_id["c1"].bm25_rank == 1
    assert by_id["c1"].score == pytest.approx(1 / 63 + 1 / 61)
    # d1 matched only the dense side (no BM25 terms in its text).
    assert by_id["d1"].bm25_rank is None and by_id["d1"].bm25_score is None
    assert by_id["d1"].score == pytest.approx(1 / 64)

    meta = hybrid.last_meta
    assert meta["mode"] == "hybrid"
    assert meta["fusion"] == "rrf"
    assert meta["dense_top_score"] == pytest.approx(0.9)
    assert meta["dense_candidate_count"] == 4
    assert meta["bm25_candidate_count"] == 2

    payload = by_id["a1"].to_dict()
    assert payload["dense_score"] == 0.9
    assert payload["bm25_rank"] == 2
    assert payload["citation"] == "runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU"


def test_bm25_only_candidate_is_returned_without_dense_score(tmp_path):
    persist = tmp_path / "artifacts"
    _write_artifacts(persist, CHUNKS)
    store = FakeDenseStore(
        persist,
        CHUNKS,
        dense_order=["a1", "b1"],  # dense side never returns d1
        scores={"a1": 0.9, "b1": 0.8},
    )
    hybrid = HybridVectorStore(store, config=_rrf_config())
    results = hybrid.search("ttft kv cache gpu usage preemption", top_k=5)
    by_id = {result.chunk_id: result for result in results}
    assert "d1" in by_id  # lexical retriever recovered a chunk dense missed
    assert by_id["d1"].dense_score is None
    assert by_id["d1"].dense_rank is None
    assert by_id["d1"].bm25_rank == 1
    assert by_id["d1"].bm25_score > 0
    assert by_id["a1"].bm25_score is None
    assert by_id["a1"].dense_rank == 1
    # a1 (dense rank 1) ties d1 (bm25 rank 1) at 1/61; dense rank breaks the tie.
    assert results[0].chunk_id == "a1"
    assert by_id["a1"].score == pytest.approx(1 / 61)


def test_weighted_fusion_uses_normalised_bm25(tmp_path):
    store = _store(tmp_path)
    config = _rrf_config(fusion="weighted", dense_weight=2.0, bm25_weight=1.0)
    hybrid = HybridVectorStore(store, config=config)
    results = hybrid.search("pod pending node selector", top_k=5)
    max_bm25 = max(
        result.bm25_score for result in results if result.bm25_score is not None
    )
    for result in results:
        expected = 2.0 * (result.dense_score or 0.0) + 1.0 * (
            (result.bm25_score or 0.0) / max_bm25
        )
        assert result.score == pytest.approx(expected)
    assert hybrid.last_meta["fusion"] == "weighted"


def test_hybrid_forwards_category_filter(tmp_path):
    store = _store(tmp_path)
    hybrid = HybridVectorStore(store, config=_rrf_config())
    results = hybrid.search("ttft kv cache", top_k=5, category="vllm")
    assert [result.chunk_id for result in results] == ["d1"]
    assert all(result.category == "vllm" for result in results)
    assert store.calls[-1]["category"] == "vllm"


# -- dense fallback ---------------------------------------------------------
def test_missing_chunks_file_falls_back_to_dense(tmp_path):
    persist = tmp_path / "artifacts"
    persist.mkdir()
    store = FakeDenseStore(
        persist,
        CHUNKS,
        ["a1", "b1", "c1", "d1"],
        {"a1": 0.9, "b1": 0.8, "c1": 0.7, "d1": 0.6},
    )
    hybrid = HybridVectorStore(store, config=_rrf_config())
    results = hybrid.search("pod pending node selector", top_k=5)
    assert [result.chunk_id for result in results] == ["a1", "b1", "c1", "d1"]
    meta = hybrid.last_meta
    assert meta["mode"] == "dense-fallback"
    assert meta["fallback"] is True
    assert meta["dense_top_score"] == pytest.approx(0.9)
    assert "chunks.jsonl" in meta["fallback_reason"]


def test_stale_chunks_digest_falls_back_to_dense(tmp_path):
    persist = tmp_path / "artifacts"
    _write_artifacts(persist, CHUNKS, digest="deadbeef")
    store = FakeDenseStore(
        persist,
        CHUNKS,
        ["a1", "b1", "c1", "d1"],
        {"a1": 0.9, "b1": 0.8, "c1": 0.7, "d1": 0.6},
    )
    hybrid = HybridVectorStore(store, config=_rrf_config())
    results = hybrid.search("pod pending node selector", top_k=5)
    assert [result.chunk_id for result in results] == ["a1", "b1", "c1", "d1"]
    assert hybrid.last_meta["mode"] == "dense-fallback"
    assert "manifest" in hybrid.last_meta["fallback_reason"]


def test_count_mismatch_falls_back_to_dense(tmp_path):
    store = _store(tmp_path, count_override=5)
    hybrid = HybridVectorStore(store, config=_rrf_config())
    results = hybrid.search("pod pending node selector", top_k=5)
    assert [result.chunk_id for result in results] == ["a1", "b1", "c1", "d1"]
    assert hybrid.last_meta["mode"] == "dense-fallback"
    assert "collection has 5" in hybrid.last_meta["fallback_reason"]


def test_index_and_reset_invalidate_bm25_cache(tmp_path):
    store = _store(tmp_path)
    hybrid = HybridVectorStore(store, config=_rrf_config())
    hybrid.search("pod pending", top_k=3)
    assert hybrid._bm25 is not None
    hybrid.index(CHUNKS)
    assert hybrid._bm25 is None
    hybrid.reset()
    assert hybrid._loaded is False


# -- configuration / create_store ------------------------------------------
def test_hybrid_config_from_env(monkeypatch):
    monkeypatch.delenv("RAG_HYBRID", raising=False)
    monkeypatch.delenv("RAG_HYBRID_FUSION", raising=False)
    assert HybridConfig.from_env().enabled is False

    monkeypatch.setenv("RAG_HYBRID", "true")
    assert HybridConfig.from_env().enabled is True
    assert HybridConfig.from_env(enabled=False).enabled is False

    monkeypatch.setenv("RAG_HYBRID", "rrf")
    monkeypatch.setenv("RAG_HYBRID_FUSION", "weighted")
    config = HybridConfig.from_env()
    assert config.enabled is True
    assert config.fusion == "rrf"  # RAG_HYBRID=rrf selects rrf explicitly

    monkeypatch.setenv("RAG_HYBRID", "true")
    monkeypatch.setenv("RAG_HYBRID_FUSION", "weighted")
    monkeypatch.setenv("RAG_HYBRID_RRF_K", "30")
    monkeypatch.setenv("RAG_HYBRID_DENSE_WEIGHT", "1.5")
    monkeypatch.setenv("RAG_HYBRID_BM25_WEIGHT", "0.25")
    monkeypatch.setenv("RAG_HYBRID_POOL", "12")
    config = HybridConfig.from_env()
    assert (config.enabled, config.fusion, config.rrf_k) == (True, "weighted", 30)
    assert (config.dense_weight, config.bm25_weight, config.pool) == (1.5, 0.25, 12)
    assert HybridConfig.from_env(enabled=False).enabled is False


def test_create_store_hybrid_defaults_to_dense_and_wraps_on_request(tmp_path, monkeypatch):
    monkeypatch.delenv("RAG_HYBRID", raising=False)
    monkeypatch.delenv("RAG_VECTOR_STORE", raising=False)

    dense = create_store(
        backend="chroma",
        persist_dir=tmp_path / "dense",
        collection="test",
        embedding=HashEmbedding(),
    )
    assert isinstance(dense, ChromaVectorStore)
    assert not isinstance(dense, HybridVectorStore)

    hybrid = create_store(
        backend="chroma",
        persist_dir=tmp_path / "hybrid",
        collection="test",
        embedding=HashEmbedding(),
        hybrid=True,
    )
    assert isinstance(hybrid, HybridVectorStore)
    assert hybrid.backend == "chroma"
    assert hybrid.retrieval_mode == "hybrid"

    # Explicit hybrid=False wins even when RAG_HYBRID=true.
    monkeypatch.setenv("RAG_HYBRID", "true")
    forced_dense = create_store(
        backend="chroma",
        persist_dir=tmp_path / "forced",
        collection="test",
        embedding=HashEmbedding(),
        hybrid=False,
    )
    assert isinstance(forced_dense, ChromaVectorStore)

    env_hybrid = create_store(
        backend="chroma",
        persist_dir=tmp_path / "env",
        collection="test",
        embedding=HashEmbedding(),
    )
    assert isinstance(env_hybrid, HybridVectorStore)
