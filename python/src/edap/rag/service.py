"""RAG service used by the FastMCP server's ``search_runbook`` tool."""
from __future__ import annotations

import logging
import os
from functools import lru_cache

from edap.rag.ingest import build_index
from edap.rag.paths import backend_name, collection_name, find_repo_root, persist_dir
from edap.rag.store import SearchResult, create_store

logger = logging.getLogger("edap.rag")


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
        return self._store

    def count(self) -> int:
        return self._ensure_store().count()

    def search(
        self, query: str, top_k: int = 5, category: str | None = None
    ) -> list[SearchResult]:
        normalized_category = category.strip().lower() if category else None
        return self._ensure_store().search(
            query, top_k=top_k, category=normalized_category
        )

    def refresh(self) -> None:
        self._store = None


@lru_cache(maxsize=1)
def get_rag() -> RunbookRAG:
    return RunbookRAG()


def search_runbook(
    query: str, top_k: int = 5, category: str | None = None
) -> dict:
    """Search the real runbook corpus and return citable chunks."""
    cleaned = (query or "").strip()
    if not cleaned:
        raise ValueError("query must not be empty")
    top_k = max(1, min(int(top_k), 10))
    results = get_rag().search(cleaned, top_k=top_k, category=category)
    return {
        "query": cleaned,
        "top_k": top_k,
        "category": category or None,
        "count": len(results),
        "results": [result.to_dict() for result in results],
    }
