"""Tests for the query-embedding LRU cache and ONNX thread resolution."""
from __future__ import annotations

import os

import pytest

from edap.rag.embeddings import (
    ChromaDefaultEmbedding,
    QueryEmbeddingCache,
    get_embedding_provider,
    resolve_embed_threads,
)


class FakeFunction:
    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    def __call__(self, texts: list[str]) -> list[list[float]]:
        self.calls.append(list(texts))
        return [[float(len(text)), 1.0] for text in texts]


def test_lru_eviction_and_stats():
    cache = QueryEmbeddingCache(2)
    cache.put("a", [1.0])
    cache.put("b", [2.0])
    assert cache.get("a") == (1.0,)
    cache.put("c", [3.0])  # "b" was least recently used -> evicted
    assert cache.get("b") is None
    assert cache.get("a") == (1.0,)
    stats = cache.stats()
    assert stats["size"] == 2
    assert stats["hits"] == 2
    assert stats["misses"] == 1
    assert stats["evictions"] == 1
    assert stats["maxsize"] == 2
    cache.clear()
    assert len(cache) == 0
    assert cache.stats()["hits"] == 0


def test_disabled_cache_never_stores():
    cache = QueryEmbeddingCache(0)
    cache.put("a", [1.0])
    assert cache.get("a") is None
    assert cache.stats()["enabled"] is False
    assert cache.stats()["size"] == 0


def test_embed_query_cache_hit_miss_and_key_normalisation():
    emb = ChromaDefaultEmbedding(cache_size=8, cache_enabled=True, threads=2)
    fake = FakeFunction()
    emb._function = fake

    first = emb.embed_query("Pod Pending")
    second = emb.embed_query("Pod Pending")
    assert first == second == [11.0, 1.0]
    assert len(fake.calls) == 1  # second call served from the cache

    # The cache key is the stripped query text.
    emb.embed_query("  Pod Pending  ")
    assert len(fake.calls) == 1

    third = emb.embed_query("Pod Pending Insufficient")
    assert third == [24.0, 1.0]
    assert len(fake.calls) == 2

    stats = emb.cache_stats()
    assert stats["size"] == 2
    assert stats["hits"] == 2
    assert stats["misses"] == 2
    assert stats["hit_rate"] == 0.5
    assert stats["threads"] == 2
    assert stats["threads_mode"] == "explicit"


def test_cache_can_be_disabled():
    emb = ChromaDefaultEmbedding(cache_size=8, cache_enabled=False, threads=2)
    fake = FakeFunction()
    emb._function = fake
    assert emb.embed_query("same query") == [10.0, 1.0]
    assert emb.embed_query("same query") == [10.0, 1.0]
    assert len(fake.calls) == 2
    assert emb.cache_stats()["enabled"] is False


def test_get_embedding_provider_reads_cache_env(monkeypatch):
    monkeypatch.setenv("RAG_EMBED_CACHE", "false")
    monkeypatch.setenv("RAG_EMBED_CACHE_SIZE", "12")
    provider = get_embedding_provider()
    assert isinstance(provider, ChromaDefaultEmbedding)
    assert provider.cache.maxsize == 0

    monkeypatch.setenv("RAG_EMBED_CACHE", "true")
    monkeypatch.setenv("RAG_EMBED_CACHE_SIZE", "12")
    provider = get_embedding_provider()
    assert provider.cache.maxsize == 12


def test_resolve_embed_threads(monkeypatch):
    monkeypatch.delenv("RAG_EMBED_THREADS", raising=False)
    expected_auto = max(2, min(12, (os.cpu_count() or 4) // 2))
    assert resolve_embed_threads() == expected_auto

    monkeypatch.setenv("RAG_EMBED_THREADS", "4")
    assert resolve_embed_threads() == 4

    monkeypatch.setenv("RAG_EMBED_THREADS", "auto")
    assert resolve_embed_threads() == expected_auto

    monkeypatch.setenv("RAG_EMBED_THREADS", "0")
    assert resolve_embed_threads() is None  # keep the ONNX Runtime default

    monkeypatch.setenv("RAG_EMBED_THREADS", "not-a-number")
    assert resolve_embed_threads() is None


@pytest.mark.parametrize("value", ["false", "0", "no", "off"])
def test_cache_env_disable_values(monkeypatch, value):
    monkeypatch.setenv("RAG_EMBED_CACHE", value)
    provider = get_embedding_provider()
    assert provider.cache.maxsize == 0
