"""Hybrid lexical (BM25) + dense retrieval with rank fusion for the runbook RAG.

Pure-Python BM25 avoids a new dependency and keeps the lexical index in-process
over the persisted ``chunks.jsonl`` (the same deterministic chunks the vector
store was built from). The retriever is a thin wrapper around a dense
``VectorStore``:

    dense top-N (cosine)  +  BM25 top-N  ->  RRF / weighted fusion  ->  top-k

Configuration (all optional; dense-only is the safe fallback):

- ``RAG_HYBRID`` — ``false`` (default) or ``true`` (also accepts ``rrf`` /
  ``weighted`` to select the fusion). When unset/false, ``create_store`` returns
  the plain dense store exactly as before.
- ``RAG_HYBRID_FUSION`` — ``rrf`` (default) or ``weighted``.
- ``RAG_HYBRID_RRF_K`` — RRF rank constant (default 60).
- ``RAG_HYBRID_DENSE_WEIGHT`` / ``RAG_HYBRID_BM25_WEIGHT`` — fusion weights
  (default 1.0 / 1.0).
- ``RAG_HYBRID_POOL`` — dense and BM25 candidate depth before fusion
  (default 20, the stores' own clamp).

Fusion semantics: with RRF, ``SearchResult.score`` is the fused RRF score and
``dense_score`` / ``bm25_score`` carry the component scores (and
``dense_rank`` / ``bm25_rank`` the 1-based ranks). With weighted fusion,
``score`` is ``dense_weight * dense_cosine + bm25_weight * normalised_bm25``.
Dense-only results keep their original cosine ``score`` and no extra fields, so
the default response contract is unchanged.

If the lexical index cannot be loaded or is inconsistent with the live
collection (missing/stale ``chunks.jsonl``), the wrapper logs once and falls
back to dense retrieval for that query (``mode="dense-fallback"`` in
``last_meta``); it never fails the search.
"""
from __future__ import annotations

import json
import logging
import math
import os
import re
import threading
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from edap.rag.chunking import Chunk
from edap.rag.health import chunk_ids_digest, read_manifest
from edap.rag.store import SearchResult

logger = logging.getLogger("edap.rag.hybrid")

_TOKEN_RE = re.compile(r"[a-z0-9]+")
_STOPWORDS = frozenset(
    ["a", "an", "the", "of", "to", "in", "on", "for", "and", "or", "is", "are", "was", "were", "be", "been", "being", "with", "by", "from", "at", "as", "it", "its", "this", "that", "these", "those", "what", "which", "who", "how", "why", "when", "where", "do", "does", "did", "done", "can", "could", "should", "would", "will", "shall", "may", "might", "must", "not", "no", "yes", "if", "then", "than", "so", "such", "into", "over", "under", "about", "after", "before", "between", "during", "through", "there", "their", "them", "they", "we", "you", "your", "our"]
)

DEFAULT_BM25_K1 = 1.5
DEFAULT_BM25_B = 0.75
DEFAULT_RRF_K = 60
DEFAULT_POOL = 20
DEFAULT_HYBRID_ENABLED = False


def tokenize(text: str) -> list[str]:
    """Lowercase alphanumeric tokens, minus a small English stopword list."""
    return [
        token
        for token in _TOKEN_RE.findall((text or "").lower())
        if token not in _STOPWORDS and (len(token) > 1 or token.isdigit())
    ]


@dataclass(frozen=True)
class HybridConfig:
    enabled: bool = DEFAULT_HYBRID_ENABLED
    fusion: str = "rrf"
    rrf_k: int = DEFAULT_RRF_K
    dense_weight: float = 1.0
    bm25_weight: float = 1.0
    pool: int = DEFAULT_POOL

    @classmethod
    def from_env(cls, enabled: bool | None = None) -> HybridConfig:
        raw = os.getenv("RAG_HYBRID", "").strip().lower()
        env_enabled = raw in {"1", "true", "yes", "on", "rrf", "weighted"}
        fusion = os.getenv("RAG_HYBRID_FUSION", "").strip().lower()
        if raw in {"rrf", "weighted"}:
            fusion = raw
        if fusion not in {"rrf", "weighted"}:
            fusion = "rrf"

        def _float(name: str, default: float) -> float:
            try:
                return float(os.getenv(name, str(default)))
            except ValueError:
                return default

        def _int(name: str, default: int) -> int:
            try:
                return int(os.getenv(name, str(default)))
            except ValueError:
                return default

        return cls(
            enabled=env_enabled if enabled is None else bool(enabled),
            fusion=fusion,
            rrf_k=max(1, _int("RAG_HYBRID_RRF_K", DEFAULT_RRF_K)),
            dense_weight=_float("RAG_HYBRID_DENSE_WEIGHT", 1.0),
            bm25_weight=_float("RAG_HYBRID_BM25_WEIGHT", 1.0),
            pool=max(1, _int("RAG_HYBRID_POOL", DEFAULT_POOL)),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "enabled": self.enabled,
            "fusion": self.fusion,
            "rrf_k": self.rrf_k,
            "dense_weight": self.dense_weight,
            "bm25_weight": self.bm25_weight,
            "pool": self.pool,
        }


class BM25Index:
    """Okapi BM25 over heading-enriched chunk text (pure Python, no deps)."""

    def __init__(
        self,
        chunks: Iterable[Chunk],
        k1: float = DEFAULT_BM25_K1,
        b: float = DEFAULT_BM25_B,
    ) -> None:
        self.k1 = float(k1)
        self.b = float(b)
        self.chunks: list[Chunk] = list(chunks)
        self.doc_tokens: list[list[str]] = []
        self.doc_tf: list[Counter[str]] = []
        self.doc_len: list[int] = []
        df: Counter[str] = Counter()
        for chunk in self.chunks:
            # Include title + heading path in the lexical field: headings carry
            # the variant/alert names ("Variant A: Insufficient CPU",
            # "PlatformAggregatorDLQGrowth") that symptom queries match on.
            field = f"{chunk.title} {chunk.section_path}\n{chunk.text}"
            tokens = tokenize(field)
            self.doc_tokens.append(tokens)
            tf = Counter(tokens)
            self.doc_tf.append(tf)
            self.doc_len.append(len(tokens))
            df.update(tf.keys())
        self.n_docs = len(self.chunks)
        self.avgdl = (sum(self.doc_len) / self.n_docs) if self.n_docs else 0.0
        self.df = df
        self.idf = {
            term: math.log(1.0 + (self.n_docs - freq + 0.5) / (freq + 0.5))
            for term, freq in df.items()
        }

    @classmethod
    def from_chunks_file(cls, path: str | Path) -> BM25Index:
        chunks = load_chunks_file(path)
        if not chunks:
            raise ValueError(f"no chunks found in {path}")
        return cls(chunks)

    def search(
        self,
        query: str,
        top_k: int = 5,
        category: str | None = None,
    ) -> list[tuple[Chunk, float]]:
        terms = tokenize(query)
        if not terms or not self.chunks:
            return []
        unique_terms = list(dict.fromkeys(terms))
        scored: list[tuple[Chunk, float]] = []
        for index, chunk in enumerate(self.chunks):
            if category and chunk.category != category:
                continue
            tf = self.doc_tf[index]
            dl = self.doc_len[index] or 1
            score = 0.0
            for term in unique_terms:
                freq = tf.get(term, 0)
                if not freq:
                    continue
                idf = self.idf.get(term, 0.0)
                denom = freq + self.k1 * (1.0 - self.b + self.b * dl / (self.avgdl or 1.0))
                score += idf * (freq * (self.k1 + 1.0)) / denom
                # Query-term repetition should not inflate beyond one term pass.
            if score > 0.0:
                scored.append((chunk, score))
        scored.sort(key=lambda item: (-item[1], item[0].chunk_id))
        return scored[: max(1, int(top_k))]


def load_chunks_file(path: str | Path) -> list[Chunk]:
    """Read ``chunks.jsonl`` (written by :func:`edap.rag.ingest.build_index`)."""
    file_path = Path(path)
    if not file_path.is_file():
        return []
    chunks: list[Chunk] = []
    with file_path.open("r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            chunks.append(
                Chunk(
                    chunk_id=str(row.get("chunk_id", "")),
                    source=str(row.get("source", "")),
                    title=str(row.get("title", "")),
                    section=str(row.get("section", "")),
                    section_path=str(row.get("section_path", "")),
                    category=str(row.get("category", "")),
                    chunk_index=int(row.get("chunk_index", 0) or 0),
                    text=str(row.get("text", "")),
                )
            )
    return chunks


class HybridVectorStore:
    """Dense store wrapper adding BM25 + fusion; falls back to dense safely."""

    retrieval_mode = "hybrid"

    def __init__(
        self,
        store: Any,
        config: HybridConfig | None = None,
    ) -> None:
        self.store = store
        self.config = config or HybridConfig.from_env()
        self._bm25: BM25Index | None = None
        self._bm25_error: str | None = None
        self._loaded = False
        self._lock = threading.Lock()
        self._meta_local = threading.local()

    # -- delegation ------------------------------------------------------
    @property
    def backend(self) -> str:
        return str(getattr(self.store, "backend", "unknown"))

    @property
    def embedding(self) -> Any:
        return getattr(self.store, "embedding", None)

    def __getattr__(self, name: str) -> Any:
        # Only called for attributes not found on the wrapper itself.
        return getattr(self.store, name)

    # -- VectorStore methods ---------------------------------------------
    def count(self) -> int:
        return int(self.store.count())

    def reset(self) -> None:
        self.store.reset()
        with self._lock:
            self._bm25 = None
            self._bm25_error = None
            self._loaded = False

    def index(self, chunks: list[Chunk]) -> int:
        indexed = self.store.index(chunks)
        with self._lock:
            self._bm25 = None
            self._bm25_error = None
            self._loaded = False
        return indexed

    @property
    def last_meta(self) -> dict[str, Any] | None:
        return getattr(self._meta_local, "meta", None)

    def _set_meta(self, meta: dict[str, Any]) -> None:
        self._meta_local.meta = meta

    def _ensure_bm25(self) -> BM25Index | None:
        if self._loaded:
            return self._bm25
        with self._lock:
            if self._loaded:
                return self._bm25
            self._loaded = True
            try:
                persist = Path(self.store.persist_dir)
                chunks = load_chunks_file(persist / "chunks.jsonl")
                if not chunks:
                    raise ValueError("chunks.jsonl is missing or empty")
                live = int(self.store.count())
                if live and len(chunks) != live:
                    raise ValueError(
                        f"chunks.jsonl has {len(chunks)} chunks but the collection has {live}"
                    )
                manifest = read_manifest(persist)
                if manifest and manifest.get("chunk_ids_sha256"):
                    digest = chunk_ids_digest([chunk.chunk_id for chunk in chunks])
                    if digest != manifest["chunk_ids_sha256"]:
                        raise ValueError(
                            "chunks.jsonl does not match manifest chunk_ids_sha256"
                        )
                self._bm25 = BM25Index(chunks)
                self._bm25_error = None
            except Exception as exc:  # noqa: BLE001 - dense fallback, never fail
                self._bm25 = None
                self._bm25_error = f"{type(exc).__name__}: {exc}"
                logger.warning(
                    "hybrid retrieval unavailable (%s); falling back to dense", self._bm25_error
                )
        return self._bm25

    def search(
        self, query: str, top_k: int = 5, category: str | None = None
    ) -> list[SearchResult]:
        query = query.strip()
        if not query:
            return []
        total = self.count()
        if total == 0:
            self._set_meta(
                {"mode": "hybrid", "fallback": False, "dense_top_score": None, "bm25_error": None}
            )
            return []
        top_k = max(1, min(int(top_k), total, 20))
        pool = max(top_k, min(int(self.config.pool), total, 20))
        dense = self.store.search(query, top_k=pool, category=category)
        bm25_index = self._ensure_bm25()
        bm25 = (
            bm25_index.search(query, top_k=pool, category=category)
            if bm25_index is not None
            else []
        )
        dense_top = dense[0].score if dense else None
        if not bm25:
            self._set_meta(
                {
                    "mode": "dense-fallback",
                    "fallback": True,
                    "fallback_reason": self._bm25_error or "no BM25 matches",
                    "fusion": self.config.fusion,
                    "pool": pool,
                    "dense_candidate_count": len(dense),
                    "bm25_candidate_count": 0,
                    "dense_top_score": dense_top,
                }
            )
            return dense[:top_k]

        fused = self._fuse(dense, bm25, top_k)
        self._set_meta(
            {
                "mode": "hybrid",
                "fallback": False,
                "fusion": self.config.fusion,
                "rrf_k": self.config.rrf_k,
                "dense_weight": self.config.dense_weight,
                "bm25_weight": self.config.bm25_weight,
                "pool": pool,
                "dense_candidate_count": len(dense),
                "bm25_candidate_count": len(bm25),
                "dense_top_score": dense_top,
                "bm25_error": self._bm25_error,
            }
        )
        return fused

    # -- fusion ----------------------------------------------------------
    def _fuse(
        self,
        dense: list[SearchResult],
        bm25: list[tuple[Chunk, float]],
        top_k: int,
    ) -> list[SearchResult]:
        dense_by_id: dict[str, tuple[int, SearchResult]] = {
            result.chunk_id: (rank, result) for rank, result in enumerate(dense, start=1)
        }
        bm25_by_id: dict[str, tuple[int, float, Chunk]] = {
            chunk.chunk_id: (rank, score, chunk)
            for rank, (chunk, score) in enumerate(bm25, start=1)
        }
        max_bm25 = max((score for _, score, _ in bm25_by_id.values()), default=0.0) or 1.0
        fusion = self.config.fusion
        rrf_k = self.config.rrf_k
        w_dense = self.config.dense_weight
        w_bm25 = self.config.bm25_weight

        rows: list[tuple[float, int, int, str, SearchResult]] = []
        for chunk_id in set(dense_by_id) | set(bm25_by_id):
            dense_entry = dense_by_id.get(chunk_id)
            bm25_entry = bm25_by_id.get(chunk_id)
            dense_rank = dense_entry[0] if dense_entry else None
            bm25_rank = bm25_entry[0] if bm25_entry else None
            dense_score = dense_entry[1].score if dense_entry else None
            bm25_score = bm25_entry[1] if bm25_entry else None
            if fusion == "weighted":
                fused = w_dense * (dense_score or 0.0) + w_bm25 * (
                    (bm25_score or 0.0) / max_bm25
                )
            else:
                fused = 0.0
                if dense_rank is not None:
                    fused += w_dense / (rrf_k + dense_rank)
                if bm25_rank is not None:
                    fused += w_bm25 / (rrf_k + bm25_rank)
            if dense_entry is not None:
                base = dense_entry[1]
                result = replace(
                    base,
                    score=fused,
                    dense_score=dense_score,
                    bm25_score=bm25_score,
                    dense_rank=dense_rank,
                    bm25_rank=bm25_rank,
                )
            else:
                chunk = bm25_entry[2]  # type: ignore[index]
                result = SearchResult(
                    chunk_id=chunk.chunk_id,
                    source=chunk.source,
                    title=chunk.title,
                    section=chunk.section,
                    section_path=chunk.section_path,
                    category=chunk.category,
                    text=chunk.text,
                    score=fused,
                    dense_score=None,
                    bm25_score=bm25_score,
                    dense_rank=None,
                    bm25_rank=bm25_rank,
                )
            rows.append(
                (
                    fused,
                    dense_rank if dense_rank is not None else 10**6,
                    bm25_rank if bm25_rank is not None else 10**6,
                    chunk_id,
                    result,
                )
            )
        rows.sort(key=lambda row: (-row[0], row[1], row[2], row[3]))
        return [row[4] for row in rows[:top_k]]


__all__ = [
    "DEFAULT_HYBRID_ENABLED",
    "BM25Index",
    "HybridConfig",
    "HybridVectorStore",
    "load_chunks_file",
    "tokenize",
]
