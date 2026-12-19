"""RAG service used by the FastMCP server's ``search_runbook`` tool."""
from __future__ import annotations

import logging
import os
import time
from dataclasses import dataclass, field
from functools import lru_cache
from typing import Any

from edap.rag.health import index_status as compute_index_status
from edap.rag.health import stale_warning
from edap.rag.hybrid import HybridConfig
from edap.rag.ingest import build_index
from edap.rag.paths import backend_name, collection_name, find_repo_root, persist_dir
from edap.rag.store import SearchResult, create_store
from edap.rag.trace import record_retrieval
from edap.rag.validation import evidence_gate, validate_citations

logger = logging.getLogger("edap.rag")


@dataclass
class RetrievalOutcome:
    """One retrieval call: results plus how they were produced."""

    results: list[SearchResult]
    backend: str
    mode: str
    elapsed_ms: float
    dense_top_score: float | None = None
    meta: dict[str, Any] = field(default_factory=dict)


class RunbookRAG:
    def __init__(
        self,
        repo_root: str | None = None,
        persist: str | None = None,
        collection: str | None = None,
        auto_ingest: bool | None = None,
        backend: str | None = None,
    ) -> None:
        self.repo_root = find_repo_root() if repo_root is None else repo_root
        self.backend = (backend or backend_name()).strip().lower()
        self.persist = persist or str(persist_dir(self.backend))
        self.collection = collection or collection_name()
        self.auto_ingest = (
            os.getenv("RAG_AUTO_INGEST", "true").lower() not in {"0", "false", "no"}
            if auto_ingest is None
            else auto_ingest
        )
        self._store = None
        self._startup_status: dict[str, Any] | None = None

    def _ensure_store(self):
        if self._store is None:
            store = create_store(
                backend=self.backend,
                persist_dir=self.persist,
                collection=self.collection,
            )
            if store.count() == 0 and self.auto_ingest:
                logger.info("RAG index is empty; building from runbooks/reports/docs")
                build_index(
                    root=self.repo_root,
                    persist_path=self.persist,
                    collection=self.collection,
                    force=False,
                    store=store,
                    backend=self.backend,
                )
            self._store = store
            # Startup freshness check: an old index silently serves old content.
            # Warn loudly (and expose the report via index_status / MCP).
            try:
                status = compute_index_status(
                    repo_root=self.repo_root,
                    persist=self.persist,
                    collection=self.collection,
                    backend=self.backend,
                    store=store,
                )
                self._startup_status = status
                warning = stale_warning(status)
                if warning:
                    logger.warning(warning)
                else:
                    logger.info(
                        "RAG index fresh: %s chunks from %s sources (live=%s, backend=%s)",
                        status.get("corpus_chunks"),
                        status.get("corpus_sources"),
                        status.get("live_count"),
                        self.backend,
                    )
            except Exception as exc:  # noqa: BLE001 - health check must not block search
                logger.warning("RAG index freshness check failed: %s", exc)
        return self._store

    def count(self) -> int:
        return self._ensure_store().count()

    def retrieve(
        self, query: str, top_k: int = 5, category: str | None = None
    ) -> RetrievalOutcome:
        """Search and return results plus backend/mode/score metadata."""
        normalized_category = category.strip().lower() if category else None
        store = self._ensure_store()
        started = time.perf_counter()
        results = store.search(query, top_k=top_k, category=normalized_category)
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        meta = dict(getattr(store, "last_meta", None) or {})
        hybrid_store = getattr(store, "retrieval_mode", None) == "hybrid"
        mode = str(meta.get("mode") or ("hybrid" if hybrid_store else "dense"))
        if not meta:
            meta = {"mode": "dense", "fusion": None, "fallback": False}
        dense_top = meta.get("dense_top_score")
        if dense_top is None and results:
            dense_values = [
                result.dense_score if result.dense_score is not None else result.score
                for result in results
            ]
            dense_top = max(dense_values)
        return RetrievalOutcome(
            results=results,
            backend=str(getattr(store, "backend", self.backend)),
            mode=mode,
            elapsed_ms=elapsed_ms,
            dense_top_score=None if dense_top is None else float(dense_top),
            meta=meta,
        )

    def search(
        self, query: str, top_k: int = 5, category: str | None = None
    ) -> list[SearchResult]:
        normalized_category = category.strip().lower() if category else None
        return self._ensure_store().search(
            query, top_k=top_k, category=normalized_category
        )

    def cache_stats(self) -> dict[str, Any]:
        store = self._ensure_store()
        embedding = getattr(store, "embedding", None)
        if embedding is not None and hasattr(embedding, "cache_stats"):
            return embedding.cache_stats()
        return {"enabled": False}

    def index_status(self) -> dict[str, Any]:
        """Freshness report for the live index, plus retrieval/embedding config."""
        store = self._ensure_store()
        report = compute_index_status(
            repo_root=self.repo_root,
            persist=self.persist,
            collection=self.collection,
            backend=self.backend,
            store=store,
        )
        hybrid_store = getattr(store, "retrieval_mode", None) == "hybrid"
        retrieval: dict[str, Any] = {
            "mode": "hybrid" if hybrid_store else "dense",
            "hybrid": hybrid_store,
        }
        if hybrid_store:
            retrieval["hybrid_config"] = store.config.to_dict()
        else:
            retrieval["hybrid_config"] = HybridConfig.from_env().to_dict()
        report["retrieval"] = retrieval
        report["embedding"] = {
            "name": getattr(getattr(store, "embedding", None), "name", "unknown"),
            "query_cache": self.cache_stats(),
        }
        return report

    def refresh(self) -> None:
        self._store = None
        self._startup_status = None


@lru_cache(maxsize=1)
def get_rag() -> RunbookRAG:
    return RunbookRAG()


def search_runbook(
    query: str,
    top_k: int = 5,
    category: str | None = None,
    incident_id: str | None = None,
    action_id: str | None = None,
) -> dict:
    """Search the real runbook corpus and return citable chunks.

    Backward-compatible response: ``query``, ``top_k``, ``category``, ``count``
    and ``results`` are unchanged. Added (task-10) fields: ``retrieval``
    (backend/mode/fusion/latency/dense top score/trace id), ``citations_valid``
    + ``validation`` (real ``file#section`` resolution against the corpus) and
    ``evidence_gate`` (low-score/no-result gate decision), and a persisted raw
    top-k trace (see :mod:`edap.rag.trace`).
    """
    cleaned = (query or "").strip()
    if not cleaned:
        raise ValueError("query must not be empty")
    top_k = max(1, min(int(top_k), 10))
    rag = get_rag()
    outcome = rag.retrieve(cleaned, top_k=top_k, category=category)
    results = outcome.results
    validation = validate_citations(
        [result.citation for result in results], root=rag.repo_root
    )
    gate = evidence_gate(
        results=results,
        dense_top_score=outcome.dense_top_score,
        query=cleaned,
    )
    trace = record_retrieval(
        query=cleaned,
        results=results,
        backend=outcome.backend,
        mode=outcome.mode,
        top_k=top_k,
        category=category or None,
        elapsed_ms=outcome.elapsed_ms,
        dense_top_score=outcome.dense_top_score,
        retrieval=outcome.meta,
        gate=gate,
        validation=validation,
        incident_id=incident_id,
        action_id=action_id,
        root=rag.repo_root,
    )
    return {
        "query": cleaned,
        "top_k": top_k,
        "category": category or None,
        "count": len(results),
        "results": [result.to_dict() for result in results],
        "retrieval": {
            "backend": outcome.backend,
            "mode": outcome.mode,
            "fusion": outcome.meta.get("fusion"),
            "hybrid": outcome.mode == "hybrid",
            "elapsed_ms": round(outcome.elapsed_ms, 2),
            "dense_top_score": None
            if outcome.dense_top_score is None
            else round(outcome.dense_top_score, 4),
            "trace_id": trace.get("trace_id"),
            "trace_persisted": bool(trace.get("persisted")),
        },
        "citations_valid": bool(validation["all_valid"]),
        "citations_supported": bool(validation["all_supported"]),
        "validation": {
            "checked": validation["checked"],
            "valid": validation["valid"],
            "supported": validation["supported"],
            "all_valid": validation["all_valid"],
            "all_supported": validation["all_supported"],
            "invalid": [
                {"citation": item["citation"], "reason": item["reason"]}
                for item in validation["invalid"]
            ],
        },
        "evidence_gate": gate,
    }


def validate_runbook_citations(
    citations: list[str],
    quotes: list[str] | None = None,
    min_quote_overlap: float = 0.5,
) -> dict:
    """Validate ``file#section`` citations (and optional evidence quotes)."""
    rag = get_rag()
    return validate_citations(
        citations,
        quotes,
        root=rag.repo_root,
        min_quote_overlap=min_quote_overlap,
    )


def rag_index_status() -> dict:
    """Return the live RAG index freshness report via the MCP tool."""
    return get_rag().index_status()
