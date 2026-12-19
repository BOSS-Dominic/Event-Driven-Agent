"""Tests for retrieval trace persistence (JSONL, context ids, rotation, safety)."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from edap.rag.store import SearchResult
from edap.rag.trace import (
    current_retrieval_context,
    record_retrieval,
    set_retrieval_context,
    trace_enabled,
    trace_path,
)


def _result(**overrides) -> SearchResult:
    values = {
        "chunk_id": "a1",
        "source": "runbooks/kubernetes/pod-pending.md",
        "title": "Pod Pending Runbook",
        "section": "Variant A: Insufficient CPU",
        "section_path": "Pod Pending Runbook > Variant A: Insufficient CPU",
        "category": "kubernetes",
        "text": "Pod is Pending because the CPU request exceeds allocatable CPU.",
        "score": 0.0328,
        "dense_score": 0.7977,
        "bm25_score": 19.545,
        "dense_rank": 1,
        "bm25_rank": 3,
    }
    values.update(overrides)
    return SearchResult(**values)


def _read_lines(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


@pytest.fixture()
def trace_file(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "retrieval-trace.jsonl"
    monkeypatch.setenv("RAG_TRACE_ENABLED", "true")
    monkeypatch.setenv("RAG_TRACE_PATH", str(path))
    monkeypatch.delenv("RAG_TRACE_INCIDENT_ID", raising=False)
    monkeypatch.delenv("RAG_TRACE_ACTION_ID", raising=False)
    return path


def test_record_retrieval_persists_raw_topk(trace_file: Path):
    gate = {"status": "ok", "allow": True, "top_score": 0.7977}
    validation = {
        "checked": 1,
        "valid": 1,
        "supported": 1,
        "all_valid": True,
        "all_supported": True,
        "invalid": [],
    }
    info = record_retrieval(
        query="Pod Pending Insufficient cpu FailedScheduling",
        results=[_result()],
        backend="chroma",
        mode="hybrid",
        top_k=5,
        category=None,
        elapsed_ms=34.56,
        dense_top_score=0.7977,
        retrieval={"fusion": "rrf", "rrf_k": 60},
        gate=gate,
        validation=validation,
        incident_id="inc-1",
        action_id="act-1",
    )
    assert info["persisted"] is True
    assert info["trace_id"]
    assert info["path"] == str(trace_file)

    records = _read_lines(trace_file)
    assert len(records) == 1
    record = records[0]
    assert record["schema_version"] == "1.0"
    assert record["query"] == "Pod Pending Insufficient cpu FailedScheduling"
    assert record["backend"] == "chroma"
    assert record["mode"] == "hybrid"
    assert record["fusion"] == "rrf"
    assert record["top_k"] == 5
    assert record["incident_id"] == "inc-1"
    assert record["action_id"] == "act-1"
    assert record["trace_id"] == info["trace_id"]
    assert record["elapsed_ms"] == 34.56
    assert record["dense_top_score"] == 0.7977
    assert record["gate"]["status"] == "ok"
    assert record["validation"]["all_valid"] is True
    assert record["citations"] == [
        "runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU"
    ]
    result = record["results"][0]
    assert result["rank"] == 1
    assert result["citation"] == "runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU"
    assert result["text"].startswith("Pod is Pending")
    # Raw component scores/ranks are preserved for later analysis.
    assert result["score"] == 0.0328
    assert result["dense_score"] == 0.7977
    assert result["bm25_score"] == 19.545
    assert result["dense_rank"] == 1
    assert result["bm25_rank"] == 3
    # No timestamp/secrets beyond the retrieval payload.
    assert record["timestamp"].endswith("Z")
    assert "api_key" not in json.dumps(record).lower()


def test_incident_action_ids_from_context_and_env(trace_file: Path, monkeypatch):
    with set_retrieval_context(incident_id="inc-ctx", action_id="act-ctx"):
        assert current_retrieval_context() == {
            "incident_id": "inc-ctx",
            "action_id": "act-ctx",
        }
        record_retrieval(
            query="q1", results=[_result()], backend="chroma", mode="dense"
        )
    assert current_retrieval_context() == {"incident_id": None, "action_id": None}

    monkeypatch.setenv("RAG_TRACE_INCIDENT_ID", "inc-env")
    monkeypatch.setenv("RAG_TRACE_ACTION_ID", "act-env")
    record_retrieval(query="q2", results=[_result()], backend="chroma", mode="dense")
    # Explicit args win over context/env.
    record_retrieval(
        query="q3",
        results=[_result()],
        backend="chroma",
        mode="dense",
        incident_id="inc-explicit",
        action_id="act-explicit",
    )
    records = _read_lines(trace_file)
    assert records[0]["incident_id"] == "inc-ctx"
    assert records[0]["action_id"] == "act-ctx"
    assert records[1]["incident_id"] == "inc-env"
    assert records[1]["action_id"] == "act-env"
    assert records[2]["incident_id"] == "inc-explicit"
    assert records[2]["action_id"] == "act-explicit"


def test_disable_trace_writes_nothing(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("RAG_TRACE_ENABLED", "false")
    path = tmp_path / "disabled.jsonl"
    monkeypatch.setenv("RAG_TRACE_PATH", str(path))
    info = record_retrieval(
        query="q", results=[_result()], backend="chroma", mode="dense"
    )
    assert info["persisted"] is False
    assert info["reason"] == "disabled"
    assert not path.exists()
    assert trace_enabled() is False


def test_trace_path_relative_resolves_against_root(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("RAG_TRACE_PATH", "logs/custom/trace.jsonl")
    resolved = trace_path(root=tmp_path)
    assert resolved == (tmp_path / "logs" / "custom" / "trace.jsonl").resolve()


def test_rotation_keeps_one_backup(tmp_path: Path, monkeypatch):
    path = tmp_path / "rotation.jsonl"
    monkeypatch.setenv("RAG_TRACE_ENABLED", "true")
    monkeypatch.setenv("RAG_TRACE_PATH", str(path))
    monkeypatch.setenv("RAG_TRACE_MAX_BYTES", "1024")
    big = _result(text="x" * 1500)
    for index in range(4):
        info = record_retrieval(
            query=f"query-{index}", results=[big], backend="chroma", mode="dense"
        )
        assert info["persisted"] is True
    assert path.exists()
    backup = path.with_name(path.name + ".1")
    assert backup.exists()
    main_records = _read_lines(path)
    backup_records = _read_lines(backup)
    assert len(main_records) == 1
    assert len(backup_records) == 1
    assert main_records[0]["query"] == "query-3"
    assert backup_records[0]["query"] == "query-2"


def test_unwritable_trace_never_raises(tmp_path: Path, monkeypatch):
    # Point the trace at an existing directory so opening it as a file fails.
    monkeypatch.setenv("RAG_TRACE_ENABLED", "true")
    monkeypatch.setenv("RAG_TRACE_PATH", str(tmp_path))
    info = record_retrieval(
        query="q", results=[_result()], backend="chroma", mode="dense"
    )
    assert info["persisted"] is False
    assert info["error"] is not None
    assert "Error" in info["error"] or "IsADirectory" in info["error"] or info["error"]
