"""Path and environment helpers for the RAG corpus and index."""
from __future__ import annotations

import os
from pathlib import Path


def find_repo_root(start: Path | None = None) -> Path:
    """Locate the repository root (runbooks/ + docs/), independent of cwd."""
    env_root = os.getenv("EDAP_REPO_ROOT")
    if env_root:
        return Path(env_root).resolve()
    anchor = (start or Path(__file__)).resolve()
    candidates = [anchor, *anchor.parents]
    for parent in candidates:
        if (parent / "runbooks").is_dir() and (parent / "docs").is_dir():
            return parent
    return Path.cwd().resolve()


def corpus_paths() -> tuple[str, ...]:
    raw = os.getenv("RAG_CORPUS_PATHS", "").strip()
    if raw:
        return tuple(item.strip() for item in raw.split(",") if item.strip())
    from edap.rag.chunking import DEFAULT_CORPUS_PATHS

    return DEFAULT_CORPUS_PATHS


def persist_dir() -> Path:
    raw = os.getenv("RAG_PERSIST_DIR", "").strip()
    if raw:
        return Path(raw).expanduser().resolve()
    return find_repo_root() / ".edap" / "rag" / "chroma"


def collection_name() -> str:
    return os.getenv("RAG_COLLECTION", "edap_runbooks")


def backend_name() -> str:
    return os.getenv("RAG_VECTOR_STORE", "chroma").lower()
