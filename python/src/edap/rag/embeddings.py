"""Embedding providers for the local runbook RAG.

The default is Chroma's bundled ONNX all-MiniLM-L6-v2 embedding function: it
needs no API key and runs on CPU. Embeddings are computed by this module so the
same vectors can be reused by a Chroma or Qdrant backend later.

Productionization (task-10):

- **LRU query-embedding cache.** Query latency is dominated by the CPU ONNX
  forward pass (~30-450 ms depending on ONNX thread count on this host), while
  the same symptom queries recur across incidents, tools and retries. The
  cache is an in-process ``OrderedDict`` LRU keyed by the stripped query text,
  bounded by ``RAG_EMBED_CACHE_SIZE`` (default 256) and enabled by default
  (``RAG_EMBED_CACHE=false`` disables it). Only *query* embeddings are cached;
  document ingestion always embeds fresh text. The cache is not persisted
  (a process restart starts cold).
- **ONNX thread control.** Chroma's default ONNX session lets ONNX Runtime
  pick the thread count, which on a 24-logical-CPU host defaults to 24 threads
  and is ~16x slower than 12 threads for single-query MiniLM inference because
  of thread oversubscription (quiet-host benchmark, 33 queries: 478 ms mean
  with the ORT default vs 18 ms at 12 threads; 16 and 24 threads are slow
  again). ``RAG_EMBED_THREADS`` overrides the intra-op thread count; unset
  means an auto heuristic ``clamp(logical_cpus // 2, 2, 12)`` (12 on 24 logical
  CPUs); ``0`` keeps the ONNX Runtime default. The model and vectors are
  identical either way.
"""
from __future__ import annotations

import os
import threading
from collections import OrderedDict
from typing import Any, Protocol

DEFAULT_CACHE_SIZE = 256
DEFAULT_CACHE_ENABLED = True


class EmbeddingProvider(Protocol):
    name: str

    def embed_documents(self, texts: list[str]) -> list[list[float]]: ...

    def embed_query(self, text: str) -> list[float]: ...


class QueryEmbeddingCache:
    """Small thread-safe LRU cache for query embeddings."""

    def __init__(self, maxsize: int = DEFAULT_CACHE_SIZE) -> None:
        self.maxsize = max(0, int(maxsize))
        self._data: OrderedDict[str, tuple[float, ...]] = OrderedDict()
        self._lock = threading.Lock()
        self.hits = 0
        self.misses = 0
        self.evictions = 0
        self.inserts = 0

    def get(self, key: str) -> tuple[float, ...] | None:
        if self.maxsize <= 0:
            return None
        with self._lock:
            value = self._data.get(key)
            if value is None:
                self.misses += 1
                return None
            self._data.move_to_end(key)
            self.hits += 1
            return value

    def put(self, key: str, value: list[float]) -> None:
        if self.maxsize <= 0:
            return
        with self._lock:
            if key in self._data:
                self._data.move_to_end(key)
            self._data[key] = tuple(float(item) for item in value)
            self.inserts += 1
            while len(self._data) > self.maxsize:
                self._data.popitem(last=False)
                self.evictions += 1

    def clear(self) -> None:
        with self._lock:
            self._data.clear()
            self.hits = 0
            self.misses = 0
            self.evictions = 0
            self.inserts = 0

    def stats(self) -> dict[str, Any]:
        with self._lock:
            total = self.hits + self.misses
            return {
                "enabled": self.maxsize > 0,
                "maxsize": self.maxsize,
                "size": len(self._data),
                "hits": self.hits,
                "misses": self.misses,
                "inserts": self.inserts,
                "evictions": self.evictions,
                "hit_rate": round(self.hits / total, 4) if total else 0.0,
            }

    def __len__(self) -> int:
        with self._lock:
            return len(self._data)


def resolve_embed_threads() -> int | None:
    """Return the ONNX intra-op thread count to use (``None`` = ORT default)."""
    raw = os.getenv("RAG_EMBED_THREADS", "").strip().lower()
    if raw in {"", "auto"}:
        logical = os.cpu_count() or 4
        # MiniLM single-query inference is memory-bandwidth bound; half the
        # logical CPUs (capped at 12) is the measured sweet spot: on 24 logical
        # CPUs, 12 threads gave 18 ms mean vs 30 ms at 6, 23 ms at 8 and 478 ms
        # with the ONNX Runtime 24-thread default (16 and 24 threads
        # oversubscribe and are slow again).
        return max(2, min(12, logical // 2))
    try:
        value = int(raw)
    except ValueError:
        return None
    if value <= 0:
        return None  # explicit opt-out: leave ONNX Runtime's default
    return value


def _cache_enabled() -> bool:
    return os.getenv("RAG_EMBED_CACHE", "true").strip().lower() not in {
        "0",
        "false",
        "no",
        "off",
    }


def _cache_size() -> int:
    raw = os.getenv("RAG_EMBED_CACHE_SIZE", str(DEFAULT_CACHE_SIZE)).strip()
    try:
        return max(0, int(raw))
    except ValueError:
        return DEFAULT_CACHE_SIZE


def _build_onnx_function(threads: int | None) -> Any:
    """Chroma ONNX MiniLM, optionally with a tuned ONNX Runtime session."""
    if threads is None:
        from chromadb.utils.embedding_functions import DefaultEmbeddingFunction

        return DefaultEmbeddingFunction()
    try:
        from functools import cached_property

        from chromadb.utils.embedding_functions.onnx_mini_lm_l6_v2 import (
            ONNXMiniLM_L6_V2,
        )
    except Exception:  # noqa: BLE001 - internal Chroma API; fall back safely
        from chromadb.utils.embedding_functions import DefaultEmbeddingFunction

        return DefaultEmbeddingFunction()

    class TunedOnnxMiniLM(ONNXMiniLM_L6_V2):
        """Chroma's ONNX MiniLM with explicit intra-op thread count."""

        def __init__(self, threads: int) -> None:
            self._threads = threads
            super().__init__(None)

        @cached_property
        def model(self) -> Any:
            self._download_model_if_not_exists()
            so = self.ort.SessionOptions()
            so.log_severity_level = 3
            so.graph_optimization_level = self.ort.GraphOptimizationLevel.ORT_ENABLE_ALL
            so.intra_op_num_threads = int(self._threads)
            so.inter_op_num_threads = 1
            return self.ort.InferenceSession(
                os.path.join(
                    self.DOWNLOAD_PATH, self.EXTRACTED_FOLDER_NAME, "model.onnx"
                ),
                providers=self.ort.get_available_providers(),
                sess_options=so,
            )

    return TunedOnnxMiniLM(threads)


class ChromaDefaultEmbedding:
    """ONNX all-MiniLM-L6-v2 via Chroma's DefaultEmbeddingFunction."""

    name = "all-MiniLM-L6-v2 (ONNX, Chroma default)"
    dimensions = 384

    def __init__(
        self,
        cache_size: int | None = None,
        cache_enabled: bool | None = None,
        threads: int | None = None,
        use_env_threads: bool = True,
    ) -> None:
        self._function = None
        self.threads: int | None = (
            resolve_embed_threads() if use_env_threads and threads is None else threads
        )
        enabled = _cache_enabled() if cache_enabled is None else cache_enabled
        size = _cache_size() if cache_size is None else int(cache_size)
        self.cache = QueryEmbeddingCache(size if enabled else 0)
        self.cache_hits = 0
        self.cache_misses = 0

    def _get_function(self) -> Any:
        if self._function is None:
            self._function = _build_onnx_function(self.threads)
        return self._function

    def embed_documents(self, texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        vectors = self._get_function()(list(texts))
        return [[float(value) for value in vector] for vector in vectors]

    def embed_query(self, text: str) -> list[float]:
        key = text.strip()
        if self.cache.maxsize > 0:
            cached = self.cache.get(key)
            if cached is not None:
                return list(cached)
        vector = self.embed_documents([key or text])[0]
        if self.cache.maxsize > 0:
            self.cache.put(key, vector)
        return vector

    def cache_stats(self) -> dict[str, Any]:
        stats = self.cache.stats()
        stats["threads"] = self.threads
        stats["threads_mode"] = "ort-default" if self.threads is None else "explicit"
        return stats


def get_embedding_provider() -> EmbeddingProvider:
    kind = os.getenv("RAG_EMBEDDING", "chroma-default").lower()
    if kind in {"chroma-default", "chroma", "default", "minilm"}:
        return ChromaDefaultEmbedding()
    raise ValueError(
        f"unsupported RAG_EMBEDDING={kind!r}; supported: chroma-default"
    )


__all__ = [
    "ChromaDefaultEmbedding",
    "EmbeddingProvider",
    "QueryEmbeddingCache",
    "get_embedding_provider",
    "resolve_embed_threads",
]
