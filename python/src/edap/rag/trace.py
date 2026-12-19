"""Raw top-k retrieval trace persistence for the runbook RAG.

Each ``search_runbook`` call can append one JSON line describing exactly what
the retriever returned, before any downstream summarisation or truncation:

    timestamp, trace_id, incident_id, action_id, query, top_k, category,
    backend, mode (dense | hybrid | dense-fallback), fusion config,
    elapsed_ms, dense_top_score, evidence_gate, citations_valid,
    results[{rank, chunk_id, citation, source, section, section_path,
             category, score, dense_score, bm25_score, dense_rank, bm25_rank,
             text}]  (the full returned chunk text, i.e. the raw top-k payload)

Configuration:

- ``RAG_TRACE_ENABLED`` — default ``true``; set ``false`` to disable.
  (Only the MCP ``search_runbook`` path records traces; the low-level store and
  RAGAS/top-k eval scripts do not.)
- ``RAG_TRACE_PATH`` — default ``logs/retrieval/retrieval-trace.jsonl``
  (relative paths resolve against the repository root).
- ``RAG_TRACE_MAX_BYTES`` — default 5,000,000; when the next record would
  exceed it, the current file is rotated to ``<path>.1`` (one backup kept).
- ``RAG_TRACE_INCIDENT_ID`` / ``RAG_TRACE_ACTION_ID`` — optional fallbacks for
  per-call ids. Prefer ``set_retrieval_context(incident_id=..., action_id=...)``
  (a ``contextvars`` context manager) or the ``incident_id``/``action_id``
  arguments on the search API, which the consumer can pass per incident.

Secrets are never recorded: the trace contains only the query, retrieved
corpus text, scores/citations and ids. Write failures are logged and never
break the search response.
"""
from __future__ import annotations

import contextlib
import contextvars
import json
import logging
import os
import threading
import uuid
from collections.abc import Iterable, Iterator
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from edap.rag.paths import find_repo_root

logger = logging.getLogger("edap.rag.trace")

DEFAULT_TRACE_PATH = "logs/retrieval/retrieval-trace.jsonl"
DEFAULT_TRACE_MAX_BYTES = 5_000_000

_CONTEXT: contextvars.ContextVar[dict[str, str | None] | None] = contextvars.ContextVar(
    "edap_retrieval_context", default=None
)
_WRITE_LOCK = threading.Lock()


def trace_enabled() -> bool:
    return os.getenv("RAG_TRACE_ENABLED", "true").strip().lower() not in {
        "0",
        "false",
        "no",
        "off",
    }


def trace_path(root: str | Path | None = None) -> Path:
    raw = os.getenv("RAG_TRACE_PATH", "").strip() or DEFAULT_TRACE_PATH
    path = Path(raw).expanduser()
    if not path.is_absolute():
        base = Path(root).resolve() if root else find_repo_root()
        path = base / path
    return path.resolve()


def trace_max_bytes() -> int:
    try:
        return max(1024, int(os.getenv("RAG_TRACE_MAX_BYTES", str(DEFAULT_TRACE_MAX_BYTES))))
    except ValueError:
        return DEFAULT_TRACE_MAX_BYTES


def default_incident_id() -> str | None:
    return (os.getenv("RAG_TRACE_INCIDENT_ID", "") or "").strip() or None


def default_action_id() -> str | None:
    return (os.getenv("RAG_TRACE_ACTION_ID", "") or "").strip() or None


@contextlib.contextmanager
def set_retrieval_context(
    incident_id: str | None = None, action_id: str | None = None
) -> Iterator[None]:
    """Attach incident/action ids to traces written inside the ``with`` block.

    Example (consumer / agent integration)::

        with set_retrieval_context(incident_id=incident["incident_id"]):
            result = await agent.diagnose(incident)
    """
    token = _CONTEXT.set({"incident_id": incident_id, "action_id": action_id})
    try:
        yield
    finally:
        _CONTEXT.reset(token)


def current_retrieval_context() -> dict[str, str | None]:
    value = _CONTEXT.get() or {}
    return {
        "incident_id": value.get("incident_id") or default_incident_id(),
        "action_id": value.get("action_id") or default_action_id(),
    }


def _serialize_results(results: Iterable[Any]) -> list[dict[str, Any]]:
    serialized: list[dict[str, Any]] = []
    for rank, result in enumerate(results, start=1):
        if isinstance(result, dict):
            row = dict(result)
        else:
            row = result.to_dict() if hasattr(result, "to_dict") else dict(vars(result))
        serialized.append({"rank": rank, **row})
    return serialized


def _rotate_if_needed(path: Path, incoming_bytes: int, max_bytes: int) -> None:
    try:
        if not path.exists():
            return
        size = path.stat().st_size
    except OSError:
        return
    if size > 0 and size + incoming_bytes > max_bytes:
        backup = path.with_name(path.name + ".1")
        with contextlib.suppress(OSError):
            if backup.exists():
                backup.unlink()
        with contextlib.suppress(OSError):
            os.replace(path, backup)


def record_retrieval(
    *,
    query: str,
    results: Iterable[Any],
    backend: str,
    mode: str = "dense",
    top_k: int = 5,
    category: str | None = None,
    elapsed_ms: float | None = None,
    dense_top_score: float | None = None,
    retrieval: dict[str, Any] | None = None,
    gate: dict[str, Any] | None = None,
    validation: dict[str, Any] | None = None,
    incident_id: str | None = None,
    action_id: str | None = None,
    trace_id: str | None = None,
    root: str | Path | None = None,
) -> dict[str, Any]:
    """Append one retrieval trace record (no-op when tracing is disabled).

    Returns ``{"persisted", "trace_id", "path", "error"}``. Never raises.
    """
    context = current_retrieval_context()
    record_trace_id = trace_id or uuid.uuid4().hex
    if not trace_enabled():
        return {
            "persisted": False,
            "trace_id": record_trace_id,
            "path": None,
            "error": None,
            "reason": "disabled",
        }
    path = trace_path(root=root)
    try:
        serialized = _serialize_results(results)
        validation_summary: dict[str, Any] | None = None
        if validation is not None:
            validation_summary = {
                key: validation.get(key)
                for key in ("checked", "valid", "supported", "all_valid", "all_supported")
                if key in validation
            }
            validation_summary["invalid"] = [
                {"citation": item.get("citation"), "reason": item.get("reason")}
                for item in validation.get("invalid", [])
            ]
        record: dict[str, Any] = {
            "schema_version": "1.0",
            "timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "trace_id": record_trace_id,
            "incident_id": incident_id or context["incident_id"],
            "action_id": action_id or context["action_id"],
            "query": query,
            "top_k": top_k,
            "category": category,
            "backend": backend,
            "mode": mode,
            "fusion": (retrieval or {}).get("fusion"),
            "elapsed_ms": None if elapsed_ms is None else round(float(elapsed_ms), 2),
            "dense_top_score": None
            if dense_top_score is None
            else round(float(dense_top_score), 6),
            "gate": gate,
            "validation": validation_summary,
            "citations": [row.get("citation") for row in serialized],
            "results": serialized,
        }
        line = json.dumps(record, ensure_ascii=False) + "\n"
        payload = line.encode("utf-8")
        with _WRITE_LOCK:
            path.parent.mkdir(parents=True, exist_ok=True)
            _rotate_if_needed(path, len(payload), trace_max_bytes())
            with path.open("ab") as handle:
                handle.write(payload)
        return {"persisted": True, "trace_id": record_trace_id, "path": str(path), "error": None}
    except Exception as exc:  # noqa: BLE001 - never break retrieval on trace failure
        logger.warning("could not persist retrieval trace to %s: %s", path, exc)
        return {
            "persisted": False,
            "trace_id": record_trace_id,
            "path": str(path),
            "error": f"{type(exc).__name__}: {exc}",
        }


__all__ = [
    "DEFAULT_TRACE_MAX_BYTES",
    "DEFAULT_TRACE_PATH",
    "current_retrieval_context",
    "default_action_id",
    "default_incident_id",
    "record_retrieval",
    "set_retrieval_context",
    "trace_enabled",
    "trace_max_bytes",
    "trace_path",
]
