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


def persist_dir(backend: str | None = None) -> Path:
    """Directory for the local index (Chroma) or run artifacts (manifest/chunks).

    Defaults to the legacy ``.edap/rag/chroma``. When the selected backend is
    Qdrant and the configured path is still that legacy Chroma default (for
    example because ``.env`` was written before the Qdrant backend existed), the
    Qdrant artifacts go to ``.edap/rag/qdrant`` instead so they never overwrite
    the Chroma ``manifest.json``/``chunks.jsonl``. An explicitly customised path
    is always respected.
    """
    selected = (backend or backend_name()).strip().lower()
    raw = os.getenv("RAG_PERSIST_DIR", "").strip()
    if raw:
        path = Path(raw).expanduser().resolve()
    else:
        path = (find_repo_root() / ".edap" / "rag" / "chroma").resolve()
    if selected == "qdrant" and path.name == "chroma" and path.parent.name == "rag":
        return path.parent / "qdrant"
    return path


def collection_name() -> str:
    return os.getenv("RAG_COLLECTION", "edap_runbooks")


def backend_name() -> str:
    return os.getenv("RAG_VECTOR_STORE", "chroma").strip().lower()


def qdrant_url() -> str:
    return os.getenv("RAG_QDRANT_URL", "http://127.0.0.1:6333").strip()


def qdrant_api_key() -> str | None:
    raw = os.getenv("RAG_QDRANT_API_KEY", "").strip()
    return raw or None


def qdrant_path() -> str | None:
    """Optional embedded/local Qdrant storage directory (no server needed)."""
    raw = os.getenv("RAG_QDRANT_PATH", "").strip()
    return raw or None


def qdrant_timeout() -> float:
    raw = os.getenv("RAG_QDRANT_TIMEOUT", "10").strip()
    try:
        return float(raw)
    except ValueError:
        return 10.0
