"""Index freshness / health checks for the runbook RAG.

The vector index is local and gitignored; the Markdown corpus is checked in. A
stale index (for example the old 131-chunk Chroma build left behind after the
platform runbooks were added) retrieves from an older corpus without failing,
so the MCP server must be able to detect and report it.

``index_status`` compares, without mutating anything:

- the current corpus chunks (``build_chunks`` -> ``chunk_ids_sha256``),
- the persisted ``chunks.jsonl`` ids,
- ``manifest.json`` (chunk count, corpus digest, build time), and
- the live collection count (Chroma/Qdrant).

It returns a JSON-friendly dict with ``status`` in ``ok | stale | empty |
unavailable`` and human-readable ``reasons``. ``runbook_rag`` logs a warning on
startup when the index is stale; the MCP tool ``rag_index_status`` exposes the
same report to operators/agents, and ``scripts/reindex_rag.ps1`` rebuilds,
backs up and rolls back the index.
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from edap.rag.chunking import Chunk, build_chunks
from edap.rag.paths import (
    backend_name,
    collection_name,
    corpus_paths,
    find_repo_root,
    persist_dir,
)

MANIFEST_FILE = "manifest.json"
CHUNKS_FILE = "chunks.jsonl"


def chunk_ids_digest(chunk_ids: list[str] | set[str]) -> str:
    """Stable SHA256 over the sorted chunk ids (ids hash source+path+text)."""
    digest = hashlib.sha256()
    for chunk_id in sorted(chunk_ids):
        digest.update(chunk_id.encode("utf-8"))
        digest.update(b"\n")
    return digest.hexdigest()


def expected_digest(chunks: list[Chunk]) -> str:
    return chunk_ids_digest([chunk.chunk_id for chunk in chunks])


def read_manifest(persist: str | Path) -> dict[str, Any] | None:
    path = Path(persist) / MANIFEST_FILE
    if not path.is_file():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def read_chunk_ids(persist: str | Path) -> list[str]:
    path = Path(persist) / CHUNKS_FILE
    if not path.is_file():
        return []
    ids: list[str] = []
    try:
        with path.open("r", encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                try:
                    ids.append(str(json.loads(line).get("chunk_id", "")))
                except json.JSONDecodeError:
                    continue
    except OSError:
        return []
    return [chunk_id for chunk_id in ids if chunk_id]


def index_status(
    repo_root: str | Path | None = None,
    persist: str | Path | None = None,
    collection: str | None = None,
    backend: str | None = None,
    store: Any | None = None,
    include_store: bool = True,
) -> dict[str, Any]:
    """Compare the persisted index with the current corpus and live store.

    Read-only: never rebuilds, never writes. ``store`` may be passed to reuse an
    already-open backend (the MCP service does this); otherwise a short-lived
    store is created (unless ``include_store=False``).
    """
    selected = (backend or backend_name()).strip().lower()
    root = Path(repo_root).resolve() if repo_root else find_repo_root()
    artifacts = Path(persist).resolve() if persist else persist_dir(selected)
    target_collection = collection or collection_name()

    chunks = build_chunks(root, paths=corpus_paths())
    expected_ids = [chunk.chunk_id for chunk in chunks]
    expected_id_set = set(expected_ids)
    expected_sha = chunk_ids_digest(expected_ids)
    manifest = read_manifest(artifacts) or {}
    indexed_ids = read_chunk_ids(artifacts)
    indexed_id_set = set(indexed_ids)
    indexed_sha = chunk_ids_digest(indexed_ids) if indexed_ids else None

    live_count: int | None = None
    store_error: str | None = None
    if include_store:
        try:
            active_store = store
            if active_store is None:
                from edap.rag.store import create_store

                active_store = create_store(
                    backend=selected,
                    persist_dir=artifacts,
                    collection=target_collection,
                )
            live_count = int(active_store.count())
        except Exception as exc:  # noqa: BLE001 - reported, never fatal
            store_error = f"{type(exc).__name__}: {exc}"

    reasons: list[str] = []
    if not manifest:
        reasons.append(f"{MANIFEST_FILE} is missing from {artifacts}")
    else:
        manifest_count = manifest.get("chunk_count")
        if manifest_count != len(expected_ids):
            reasons.append(
                f"manifest chunk_count={manifest_count} != current corpus chunks={len(expected_ids)}"
            )
        manifest_sha = manifest.get("chunk_ids_sha256")
        if manifest_sha and manifest_sha != expected_sha:
            reasons.append("manifest chunk_ids_sha256 differs from the current corpus")
        elif not manifest_sha:
            reasons.append(
                "manifest has no chunk_ids_sha256 (legacy build); freshness is "
                "checked against chunks.jsonl only"
            )
    if not indexed_ids:
        reasons.append(f"{CHUNKS_FILE} is missing or empty in {artifacts}")
    elif indexed_id_set != expected_id_set:
        missing = len(expected_id_set - indexed_id_set)
        extra = len(indexed_id_set - expected_id_set)
        reasons.append(
            f"chunks.jsonl differs from the current corpus "
            f"({missing} current chunks missing, {extra} stale chunks)"
        )
    if include_store:
        if store_error is not None:
            reasons.append(f"live collection count failed: {store_error}")
        elif live_count != len(expected_ids):
            reasons.append(
                f"live collection count={live_count} != current corpus chunks={len(expected_ids)}"
            )
        if manifest and live_count is not None and manifest.get("chunk_count") != live_count:
            reasons.append(
                f"manifest chunk_count={manifest.get('chunk_count')} != live collection count={live_count}"
            )

    if store_error is not None:
        status = "unavailable"
    elif (live_count == 0) or (not manifest and not indexed_ids):
        status = "empty"
    elif reasons:
        status = "stale"
    else:
        status = "ok"

    return {
        "status": status,
        "stale": status == "stale",
        "backend": selected,
        "collection": target_collection,
        "persist_dir": str(artifacts),
        "repo_root": str(root),
        "corpus_paths": list(corpus_paths()),
        "corpus_chunks": len(expected_ids),
        "corpus_sources": len({chunk.source for chunk in chunks}),
        "corpus_chunk_ids_sha256": expected_sha,
        "indexed_chunks": len(indexed_ids) if indexed_ids else None,
        "indexed_chunk_ids_sha256": indexed_sha,
        "manifest_chunk_count": manifest.get("chunk_count"),
        "manifest_created_at": manifest.get("created_at"),
        "manifest_chunk_ids_sha256": manifest.get("chunk_ids_sha256"),
        "manifest_backend": manifest.get("backend"),
        "manifest_sources": len(manifest.get("sources") or []) or None,
        "live_count": live_count,
        "store_error": store_error,
        "reasons": reasons,
        "checked_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
    }


def stale_warning(status: dict[str, Any]) -> str | None:
    """One-line operator warning when the index is stale/empty, else ``None``."""
    if status.get("status") == "ok":
        return None
    reasons = "; ".join(status.get("reasons") or []) or status.get("status", "unknown")
    return (
        f"RAG index is {status.get('status')} at {status.get('persist_dir')} "
        f"(corpus={status.get('corpus_chunks')} chunks, live={status.get('live_count')}): "
        f"{reasons}. Rebuild with scripts/reindex_rag.ps1 and restart the MCP server."
    )


__all__ = [
    "CHUNKS_FILE",
    "MANIFEST_FILE",
    "chunk_ids_digest",
    "expected_digest",
    "index_status",
    "read_chunk_ids",
    "read_manifest",
    "stale_warning",
]
