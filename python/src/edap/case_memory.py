"""Persistent incident-case memory with deterministic retrieval and feedback.

Storage is a plain JSONL file (``.edap/memory/cases.jsonl``) plus an append-only
``feedback.jsonl`` audit trail, so no database or vector-store dependency is
needed. Retrieval is deterministic and explainable: TF-IDF cosine over the
incident text, boosted by exact type / alertname / workload matches and a small
bonus for cases whose remediation has already been executed and verified. This
is deliberately lightweight (a few hundred cases at most) and was chosen over
adding an embedding/vector-store dependency for a corpus this size; the
interface (:meth:`CaseMemory.search`) is the seam where an embedding index
could be added later.

A case records:

* incident summary/fingerprint/type/workload/alertnames/labels (and, for a
  correlated incident, the member count / alertnames / member summaries);
* the diagnosis: root cause, summary, evidence, runbook citations, actions
  (including structured remediation fields);
* outcome/feedback: approved/rejected/executed/verified from the executor;
* timestamps and provenance (``live``, ``e2_seed``, ...).

Agent integration: :func:`edap.agent.DiagnosisAgent` retrieves the top-k cases
for a new incident and injects a clearly labelled, bounded "similar past cases"
section into the prompt. Past cases are historical reference only - the prompt
explicitly forbids citing them as live evidence.

Feedback: :meth:`CaseMemory.record_feedback` (also exposed as ``POST /feedback``
on the agent API and via ``scripts/record_feedback.py``) merges executor
outcomes into the matching case and appends a feedback audit line.
"""
from __future__ import annotations

import json
import math
import os
import re
import threading
import time
import uuid
from collections import Counter
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from edap.correlator import infer_workload

DEFAULT_MEMORY_DIR = ".edap/memory"
CASES_FILE = "cases.jsonl"
FEEDBACK_FILE = "feedback.jsonl"
DEFAULT_TOP_K = 3
DEFAULT_MIN_SCORE = 0.18
DEFAULT_MAX_CONTEXT_CHARS = 2400

# Retrieval weights: cosine similarity + exact structural matches. They sum to
# 1.0 (plus a bounded 0.03 feedback bonus), so scores are comparable across
# queries and cases.
WEIGHT_COSINE = 0.50
WEIGHT_TYPE = 0.18
WEIGHT_ALERTNAME = 0.14
WEIGHT_WORKLOAD = 0.15
FEEDBACK_BONUS = 0.03

_ACTIVE_OUTCOMES = {"approved", "executed", "verified"}

_CAMEL_RE = re.compile(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])")
_TOKEN_RE = re.compile(r"[a-z0-9]+")
_STOPWORDS = frozenset(
    {
        "a", "an", "and", "are", "as", "at", "be", "been", "but", "by", "can",
        "could", "did", "do", "does", "for", "from", "had", "has", "have", "here",
        "if", "in", "into", "is", "it", "its", "may", "might", "no", "not", "of",
        "on", "or", "per", "should", "so", "such", "than", "that", "the", "their",
        "then", "there", "this", "to", "was", "were", "when", "which", "while",
        "will", "with", "would",
    }
)

# Labels worth keeping in a case record / using for matching. The scrape
# ``service``/``job``/``instance``/``prometheus`` labels describe Prometheus,
# not the workload, so they are deliberately excluded.
_INCIDENT_LABELS = (
    "alertname", "namespace", "pod", "container", "deployment",
    "persistentvolumeclaim", "reason", "phase", "node", "severity",
)
_LABEL_KEYS = (
    "deployment", "deployment_name", "app.kubernetes.io/name", "k8s_deployment",
)

# Feedback alias -> canonical decision.
_DECISION_ALIASES = {
    "approve": "approved",
    "approved": "approved",
    "reject": "rejected",
    "rejected": "rejected",
    "execute": "executed",
    "executed": "executed",
    "execute_ok": "executed",
    "failed": "failed",
    "failure": "failed",
    "verify": "verified",
    "verified": "verified",
    "verification_passed": "verified",
    "verification_ok": "verified",
    "verification_failed": "verification_failed",
    "verify_failed": "verification_failed",
    "pending_approval": "pending_approval",
    "pending": "pending_approval",
    "proposed": "proposed",
    "denied": "denied",
    "policy_denied": "denied",
}


# ---------------------------------------------------------------------------
# small helpers
# ---------------------------------------------------------------------------
def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _clean_text(value: Any, limit: int | None = None) -> str:
    text = "" if value is None else str(value).strip()
    if limit is not None and len(text) > limit:
        text = text[: max(0, limit - 3)].rstrip() + "..."
    return text


def _as_bool(value: Any) -> bool | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "y", "on"}:
        return True
    if text in {"0", "false", "no", "n", "off"}:
        return False
    return None


# ---------------------------------------------------------------------------
# tokenisation / text
# ---------------------------------------------------------------------------
def tokenize(text: str) -> list[str]:
    """Deterministic lowercase tokens; camelCase split, stopwords and hash-like
    tokens (pod/ReplicaSet hashes such as ``dbb65f567``) removed."""
    spaced = _CAMEL_RE.sub(" ", str(text or ""))
    tokens: list[str] = []
    for raw in _TOKEN_RE.findall(spaced.lower()):
        if len(raw) < 2 or raw in _STOPWORDS:
            continue
        # Drop hash-like tokens: >=5 chars containing both a letter and a digit
        # (e.g. dbb65f567, hm7q6, 866ff84ffb). Short codes like 5xx stay.
        if len(raw) >= 5 and any(ch.isdigit() for ch in raw) and any(ch.isalpha() for ch in raw):
            continue
        tokens.append(raw)
    return tokens


def _alertnames(incident: dict[str, Any]) -> list[str]:
    event = incident.get("event") if isinstance(incident.get("event"), dict) else {}
    payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
    labels = payload.get("labels") if isinstance(payload.get("labels"), dict) else {}
    names: list[str] = []
    for value in (
        payload.get("alertname"),
        labels.get("alertname"),
        incident.get("alertname"),
    ):
        text = _clean_text(value)
        if text and text not in names:
            names.append(text)
    # Case records store alertnames at the profile top level (not nested under
    # event.payload), so read those too for stored cases / correlated incidents.
    for value in incident.get("alertnames") or []:
        text = _clean_text(value)
        if text and text not in names:
            names.append(text)
    correlation = incident.get("correlation") if isinstance(incident.get("correlation"), dict) else {}
    for name in correlation.get("alertnames") or []:
        text = _clean_text(name)
        if text and text not in names:
            names.append(text)
    for member in correlation.get("members") or []:
        if isinstance(member, dict):
            text = _clean_text(member.get("alertname"))
            if text and text not in names:
                names.append(text)
    return names


def _incident_types(incident: dict[str, Any]) -> list[str]:
    types: list[str] = []
    correlation = incident.get("correlation") if isinstance(incident.get("correlation"), dict) else {}
    candidates: list[Any] = [incident.get("type")]
    candidates.extend(correlation.get("types") or [])
    for member in correlation.get("members") or []:
        if isinstance(member, dict):
            candidates.append(member.get("type"))
    for value in candidates:
        text = _clean_text(value)
        if text and text not in types:
            types.append(text)
    return types


def _selected_labels(incident: dict[str, Any]) -> dict[str, str]:
    event = incident.get("event") if isinstance(incident.get("event"), dict) else {}
    payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
    raw = payload.get("labels") if isinstance(payload.get("labels"), dict) else incident.get("labels")
    if not isinstance(raw, dict):
        return {}
    selected: dict[str, str] = {}
    for key in _INCIDENT_LABELS + _LABEL_KEYS:
        value = raw.get(key)
        if value not in (None, ""):
            selected[key] = _clean_text(value)
    return selected


def _annotations(incident: dict[str, Any]) -> dict[str, str]:
    event = incident.get("event") if isinstance(incident.get("event"), dict) else {}
    payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
    raw = payload.get("annotations") if isinstance(payload.get("annotations"), dict) else {}
    return {
        str(key): _clean_text(value)
        for key, value in raw.items()
        if _clean_text(value)
    }


def incident_summary(incident: dict[str, Any]) -> str:
    """One-line human summary of an incident (or correlated storm)."""
    workload = infer_workload(incident)
    annotations = _annotations(incident)
    correlation = incident.get("correlation") if isinstance(incident.get("correlation"), dict) else {}
    target = workload.get("deployment") or workload.get("pvc") or workload.get("pod") or ""
    ns = workload.get("namespace", "unknown")
    base = _clean_text(correlation.get("group_key")) or (
        f"{ns}/{workload.get('kind')}/{target}" if target else f"{ns}/{incident.get('type', 'incident')}"
    )
    if correlation.get("member_count"):
        alerts = ", ".join(_clean_text(name) for name in correlation.get("alertnames") or []) or "alerts"
        return (
            f"correlated storm: {correlation.get('member_count')} alerts ({alerts}) for {base}"
        )
    if annotations.get("summary"):
        return f"{annotations['summary']} [{base}]"
    return f"{incident.get('type', 'incident')} on {base}"


def incident_text(incident: dict[str, Any]) -> str:
    """Text used for lexical matching: type, alertnames, workload, symptoms."""
    workload = infer_workload(incident)
    annotations = _annotations(incident)
    labels = _selected_labels(incident)
    parts: list[str] = [
        str(incident.get("type", "")),
        str(incident.get("severity", "")),
        " ".join(_incident_types(incident)),
        " ".join(_alertnames(incident)),
        str(workload.get("namespace", "")),
        str(workload.get("kind", "")),
        str(workload.get("target", "")),
        str(workload.get("deployment", "")),
        str(workload.get("pvc", "")),
        labels.get("container", ""),
        labels.get("reason", ""),
        labels.get("phase", ""),
        annotations.get("summary", ""),
        annotations.get("description", ""),
    ]
    correlation = incident.get("correlation") if isinstance(incident.get("correlation"), dict) else {}
    for member in correlation.get("members") or []:
        if isinstance(member, dict):
            member_annotations = member.get("annotations") or {}
            if isinstance(member_annotations, dict):
                parts.append(str(member_annotations.get("summary", "")))
                parts.append(str(member_annotations.get("description", "")))
    return " ".join(part for part in parts if part)


def _case_incident_text(case: dict[str, Any]) -> str:
    incident = case.get("incident") if isinstance(case.get("incident"), dict) else {}
    diagnosis = case.get("diagnosis") if isinstance(case.get("diagnosis"), dict) else {}
    parts = [incident_text(incident), str(diagnosis.get("root_cause", "")), str(diagnosis.get("summary", ""))]
    actions = diagnosis.get("actions") or []
    for action in actions[:3]:
        if isinstance(action, dict):
            parts.append(str(action.get("action", "")))
            parts.append(str(action.get("operation", "")))
    parts.extend(str(citation) for citation in (diagnosis.get("citations") or [])[:5])
    return " ".join(part for part in parts if part)


# ---------------------------------------------------------------------------
# case construction
# ---------------------------------------------------------------------------
def _bound_evidence(evidence: Any, *, max_items: int = 12, max_detail: int = 500) -> list[dict[str, str]]:
    bounded: list[dict[str, str]] = []
    for item in list(evidence or [])[:max_items]:
        if not isinstance(item, dict):
            continue
        source = _clean_text(item.get("source"), 300)
        detail = _clean_text(item.get("detail"), max_detail)
        if source and detail:
            bounded.append({"source": source, "detail": detail})
    return bounded


def _citations_from_evidence(evidence: Iterable[dict[str, str]]) -> list[str]:
    citations: list[str] = []
    for item in evidence:
        source = str(item.get("source", ""))
        lowered = source.lower()
        has_citation_shape = "#" in source or any(
            prefix in lowered for prefix in ("runbooks/", "reports/", "docs/")
        )
        if has_citation_shape and source and source not in citations:
            citations.append(source)
    return citations[:8]


def _bound_actions(actions: Any) -> list[dict[str, Any]]:
    bounded: list[dict[str, Any]] = []
    for action in list(actions or [])[:6]:
        if not isinstance(action, dict):
            continue
        item: dict[str, Any] = {
            "action": _clean_text(action.get("action"), 600),
            "target": _clean_text(action.get("target"), 300),
            "reason": _clean_text(action.get("reason"), 500),
            # Stored proposals are always approval-gated, regardless of what an
            # older/model-produced record claimed ("never trust the model flag").
            "requires_approval": True,
            "operation": _clean_text(action.get("operation")),
            "namespace": _clean_text(action.get("namespace")),
            "deployment": _clean_text(action.get("deployment")),
            "params": action.get("params") if isinstance(action.get("params"), dict) else {},
        }
        if not item["action"]:
            continue
        bounded.append(item)
    return bounded


def _diagnosis_dict(diagnosis: Any) -> dict[str, Any]:
    if diagnosis is None:
        return {}
    if hasattr(diagnosis, "model_dump"):
        return dict(diagnosis.model_dump())
    if isinstance(diagnosis, dict):
        return dict(diagnosis)
    return {}


def build_case(
    incident: dict[str, Any],
    diagnosis: Any,
    *,
    action_id: str = "",
    source: str = "live",
    outcome_state: str = "proposed",
    metadata: dict[str, Any] | None = None,
    case_id: str | None = None,
    created_at: str | None = None,
    feedback: dict[str, Any] | None = None,
    outcome: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build a persistable case record from an incident and a diagnosis."""
    diag = _diagnosis_dict(diagnosis)
    evidence = _bound_evidence(diag.get("evidence"))
    workload = infer_workload(incident)
    correlation = incident.get("correlation") if isinstance(incident.get("correlation"), dict) else {}
    incident_id = _clean_text(incident.get("incident_id"))
    now = created_at or utc_now()
    resolved_id = case_id or str(
        uuid.uuid5(
            uuid.NAMESPACE_URL,
            f"edap:memory:case:{incident_id or action_id or now}",
        )
    )
    incident_profile: dict[str, Any] = {
        "incident_id": incident_id,
        "correlation_id": _clean_text(incident.get("correlation_id") or correlation.get("correlation_id")),
        "type": _clean_text(incident.get("type")),
        "types": _incident_types(incident),
        "severity": _clean_text(incident.get("severity")),
        "fingerprint": _clean_text(incident.get("fingerprint")),
        "namespace": workload.get("namespace", "unknown"),
        "kind": workload.get("kind", "fallback"),
        "deployment": workload.get("deployment", ""),
        "pod": workload.get("pod", ""),
        "pvc": workload.get("pvc", ""),
        "alertnames": _alertnames(incident),
        "labels": _selected_labels(incident),
        "annotations": _annotations(incident),
        "summary": incident_summary(incident),
        "correlated": bool(correlation),
        "member_count": int(correlation.get("member_count") or 1),
        "event_count": int(incident.get("event_count") or 1),
        "window_start": _clean_text(incident.get("window_start")),
        "window_end": _clean_text(incident.get("window_end")),
        "first_seen": _clean_text(incident.get("first_seen")),
        "last_seen": _clean_text(incident.get("last_seen")),
        "correlation": {
            "group_key": _clean_text(correlation.get("group_key")),
            "member_incident_ids": list(correlation.get("member_incident_ids") or []),
            "alertnames": list(correlation.get("alertnames") or []),
            "types": list(correlation.get("types") or []),
            "max_severity": _clean_text(correlation.get("max_severity")),
        }
        if correlation
        else {},
    }
    diagnosis_record: dict[str, Any] = {
        "status": _clean_text(diag.get("status")),
        "root_cause": _clean_text(diag.get("root_cause"), 1600),
        "summary": _clean_text(diag.get("summary"), 1600),
        "suggestion": _clean_text(diag.get("suggestion"), 800),
        "severity": _clean_text(diag.get("severity")),
        "confidence": diag.get("confidence"),
        "evidence": evidence,
        "citations": _citations_from_evidence(evidence),
        "actions": _bound_actions(diag.get("actions")),
        "requires_approval": True,
    }
    base_outcome: dict[str, Any] = {
        "state": outcome_state or "unknown",
        "executed": False,
        "verified": None,
        "execution_mode": "",
        "verification": None,
        "approved_at": "",
        "rejected_at": "",
        "executed_at": "",
        "failed_at": "",
        "verified_at": "",
        "last_feedback_at": "",
        "feedback_count": 0,
    }
    if outcome:
        base_outcome.update(outcome)
    case: dict[str, Any] = {
        "case_id": resolved_id,
        "schema_version": "1.0",
        "created_at": now,
        "updated_at": now,
        "source": source,
        "action_id": _clean_text(action_id),
        "incident": incident_profile,
        "diagnosis": diagnosis_record,
        "actions": diagnosis_record["actions"],
        "outcome": base_outcome,
        "feedback": dict(feedback or {}),
        "metadata": dict(metadata or {}),
    }
    return case


# ---------------------------------------------------------------------------
# feedback normalisation and outcome merge
# ---------------------------------------------------------------------------
def normalize_feedback(feedback: dict[str, Any]) -> dict[str, Any]:
    """Normalise a feedback payload from the API, script or executor.

    Accepts any of ``decision``/``state``/``event``/``outcome`` for the
    decision, and booleans as JSON bools or "true"/"false" strings. Unknown
    JSON-serialisable keys are preserved (bounded) so executor-specific fields
    such as ``verification`` or ``execution_mode`` are not lost.
    """
    if not isinstance(feedback, dict):
        raise TypeError("feedback must be a JSON object")
    out: dict[str, Any] = {}
    raw_decision = (
        feedback.get("decision")
        or feedback.get("state")
        or feedback.get("event")
        or feedback.get("outcome")
        or ""
    )
    decision = _DECISION_ALIASES.get(str(raw_decision).strip().lower(), str(raw_decision).strip().lower())
    if decision:
        out["decision"] = decision
    for key in ("approved", "rejected", "executed", "failed", "verified"):
        value = _as_bool(feedback.get(key))
        if value is not None:
            out[key] = value
    for key in (
        "incident_id", "action_id", "case_id", "actor", "note", "decision_note",
        "source", "execution_mode", "verification", "executor_state", "state",
        "policy", "error",
    ):
        value = feedback.get(key)
        if value in (None, ""):
            continue
        if key in {"verification", "policy"} and isinstance(value, dict):
            out[key] = value
        elif isinstance(value, (str, int, float, bool)):
            out[key] = _clean_text(value, 2000) if isinstance(value, str) else value
        elif value is not None:
            out[key] = value
    for key in ("approved_at", "rejected_at", "executed_at", "failed_at", "verified_at"):
        value = feedback.get(key)
        if value not in (None, ""):
            out[key] = _clean_text(value)
    for key in ("timestamps", "extra"):
        value = feedback.get(key)
        if isinstance(value, dict):
            out[key] = value
    return out


def _merge_outcome(outcome: dict[str, Any], feedback: dict[str, Any], now: str) -> dict[str, Any]:
    merged = dict(outcome or {})
    decision = _clean_text(feedback.get("decision")).lower()
    if decision:
        merged["last_decision"] = decision
    if feedback.get("executed") is True:
        merged["executed"] = True
    if feedback.get("verified") is not None:
        merged["verified"] = bool(feedback["verified"])
    if feedback.get("verification") not in (None, ""):
        merged["verification"] = feedback["verification"]
    if feedback.get("execution_mode"):
        merged["execution_mode"] = _clean_text(feedback["execution_mode"])
    if feedback.get("executor_state"):
        merged["executor_state"] = _clean_text(feedback["executor_state"])
    if feedback.get("policy"):
        merged["policy"] = feedback["policy"]
    if feedback.get("actor"):
        merged["last_actor"] = _clean_text(feedback["actor"])
    for key in ("approved_at", "rejected_at", "executed_at", "failed_at", "verified_at"):
        value = feedback.get(key)
        if value:
            merged[key] = _clean_text(value)
    if feedback.get("approved") is True and not merged.get("approved_at"):
        merged["approved_at"] = _clean_text(feedback.get("approved_at") or now)
    if feedback.get("rejected") is True and not merged.get("rejected_at"):
        merged["rejected_at"] = _clean_text(feedback.get("rejected_at") or now)
    if feedback.get("executed") is True and not merged.get("executed_at"):
        merged["executed_at"] = _clean_text(feedback.get("executed_at") or now)
    if feedback.get("failed") is True and not merged.get("failed_at"):
        merged["failed_at"] = _clean_text(feedback.get("failed_at") or now)
    # A decision without explicit booleans (e.g. {"decision": "approved"}) still
    # stamps the matching timestamp.
    decision_timestamps = {
        "approved": "approved_at",
        "rejected": "rejected_at",
        "executed": "executed_at",
        "failed": "failed_at",
        "verified": "verified_at",
    }
    decision_stamp = decision_timestamps.get(decision)
    if decision_stamp and not merged.get(decision_stamp):
        merged[decision_stamp] = _clean_text(feedback.get(decision_stamp) or now)

    # Outcome state precedence: a later decision refines the earlier state.
    state = _clean_text(merged.get("state")) or "unknown"
    if feedback.get("verified") is True or decision == "verified":
        state = "verified"
    elif feedback.get("verified") is False or decision == "verification_failed":
        state = "verification_failed"
    elif feedback.get("failed") is True or decision == "failed":
        state = "failed"
    elif feedback.get("rejected") is True or decision == "rejected":
        state = "rejected"
    elif feedback.get("executed") is True or decision == "executed":
        state = "executed"
    elif feedback.get("approved") is True or decision == "approved":
        state = "approved"
    elif decision == "denied":
        state = "denied"
    elif decision in {"pending_approval", "proposed"}:
        state = decision
    # Monotonic positive states: a late/out-of-order approval or execution event
    # must not regress an already executed/verified case (e.g. feedback script
    # re-reads an old approved event after verification). Explicit negative
    # decisions (rejected/failed/verification_failed/denied) still replace it.
    positive_rank = {
        "proposed": 0,
        "pending_approval": 1,
        "approved": 2,
        "executed": 3,
        "verified": 4,
    }
    current_state = _clean_text(merged.get("state"))
    if (
        current_state in positive_rank
        and state in positive_rank
        and positive_rank[state] < positive_rank[current_state]
    ):
        state = current_state
    merged["state"] = state
    merged["last_feedback_at"] = now
    merged["feedback_count"] = int(merged.get("feedback_count") or 0) + 1
    return merged


# ---------------------------------------------------------------------------
# CaseMemory
# ---------------------------------------------------------------------------
class CaseMemory:
    """JSONL-backed case store with deterministic top-k retrieval."""

    def __init__(
        self,
        directory: str | os.PathLike[str] = DEFAULT_MEMORY_DIR,
        *,
        top_k: int = DEFAULT_TOP_K,
        min_score: float = DEFAULT_MIN_SCORE,
        max_context_chars: int = DEFAULT_MAX_CONTEXT_CHARS,
    ) -> None:
        self.directory = Path(directory)
        self.cases_path = self.directory / CASES_FILE
        self.feedback_path = self.directory / FEEDBACK_FILE
        self.top_k = max(1, int(top_k))
        self.min_score = float(min_score)
        self.max_context_chars = max(200, int(max_context_chars))
        self._lock = threading.RLock()
        self._cache: list[dict[str, Any]] | None = None
        self._cache_key: tuple[int, int] | None = None

    @classmethod
    def from_env(cls) -> CaseMemory:
        directory = os.getenv("AGENT_MEMORY_DIR", DEFAULT_MEMORY_DIR)
        return cls(
            directory,
            top_k=int(os.getenv("AGENT_MEMORY_TOP_K", str(DEFAULT_TOP_K))),
            min_score=float(os.getenv("AGENT_MEMORY_MIN_SCORE", str(DEFAULT_MIN_SCORE))),
            max_context_chars=int(
                os.getenv("AGENT_MEMORY_MAX_CHARS", str(DEFAULT_MAX_CONTEXT_CHARS))
            ),
        )

    # -- storage ---------------------------------------------------------
    @contextmanager
    def _file_lock(self, timeout: float = 8.0) -> Iterator[None]:
        """Best-effort cross-process write lock (lock file next to the store)."""
        self.directory.mkdir(parents=True, exist_ok=True)
        lock_path = self.directory / ".cases.lock"
        deadline = time.monotonic() + timeout
        acquired = False
        while time.monotonic() < deadline:
            try:
                fd = os.open(str(lock_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
                os.close(fd)
                acquired = True
                break
            except FileExistsError:
                try:
                    age = time.time() - lock_path.stat().st_mtime
                    if age > 30:
                        lock_path.unlink(missing_ok=True)
                        continue
                except OSError:
                    pass
                time.sleep(0.05)
            except OSError:
                break
        try:
            yield
        finally:
            if acquired:
                try:
                    lock_path.unlink(missing_ok=True)
                except OSError:
                    pass

    def _read_cases(self) -> list[dict[str, Any]]:
        try:
            stat = self.cases_path.stat()
        except FileNotFoundError:
            return []
        key = (stat.st_mtime_ns, stat.st_size)
        with self._lock:
            if self._cache is not None and self._cache_key == key:
                return [dict(case) for case in self._cache]
            cases: list[dict[str, Any]] = []
            try:
                raw = self.cases_path.read_text(encoding="utf-8")
            except OSError:
                return []
            for line in raw.splitlines():
                if not line.strip():
                    continue
                try:
                    record = json.loads(line)
                except (TypeError, ValueError):
                    continue  # tolerate a torn/corrupt line rather than lose the store
                if isinstance(record, dict) and record.get("case_id"):
                    cases.append(record)
            self._cache = cases
            self._cache_key = key
            return [dict(case) for case in cases]

    def _write_cases(self, cases: list[dict[str, Any]]) -> None:
        self.directory.mkdir(parents=True, exist_ok=True)
        payload = "\n".join(json.dumps(case, ensure_ascii=False) for case in cases)
        if payload:
            payload += "\n"
        tmp_path = self.cases_path.with_name(f".{CASES_FILE}.{os.getpid()}.{uuid.uuid4().hex[:6]}.tmp")
        tmp_path.write_text(payload, encoding="utf-8")
        for attempt in range(10):
            try:
                os.replace(tmp_path, self.cases_path)
                break
            except PermissionError:
                time.sleep(0.05 * (attempt + 1))
        else:  # pragma: no cover - windows anti-virus/file-handle edge
            tmp_path.unlink(missing_ok=True)
            raise PermissionError(f"could not replace {self.cases_path}")
        with self._lock:
            self._cache = None
            self._cache_key = None

    def _append_feedback(self, entry: dict[str, Any]) -> None:
        self.directory.mkdir(parents=True, exist_ok=True)
        with self.feedback_path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(entry, ensure_ascii=False) + "\n")
            handle.flush()

    def load_cases(self) -> list[dict[str, Any]]:
        return self._read_cases()

    def stats(self) -> dict[str, Any]:
        cases = self._read_cases()
        outcomes: Counter[str] = Counter()
        sources: Counter[str] = Counter()
        for case in cases:
            outcomes[str((case.get("outcome") or {}).get("state") or "unknown")] += 1
            sources[str(case.get("source") or "unknown")] += 1
        return {
            "directory": str(self.directory),
            "cases_path": str(self.cases_path),
            "feedback_path": str(self.feedback_path),
            "cases": len(cases),
            "outcomes": dict(sorted(outcomes.items())),
            "sources": dict(sorted(sources.items())),
            "feedback_events": self._feedback_event_count(),
        }

    def _feedback_event_count(self) -> int:
        try:
            with self.feedback_path.open("r", encoding="utf-8") as handle:
                return sum(1 for line in handle if line.strip())
        except FileNotFoundError:
            return 0

    def reset(self) -> None:
        """Delete the store files (used by seeding scripts / tests)."""
        with self._file_lock():
            for path in (self.cases_path, self.feedback_path):
                try:
                    path.unlink(missing_ok=True)
                except OSError:
                    pass
            with self._lock:
                self._cache = None
                self._cache_key = None

    # -- write paths -----------------------------------------------------
    def record_case(
        self,
        incident: dict[str, Any],
        diagnosis: Any,
        *,
        action_id: str = "",
        source: str = "live",
        outcome_state: str = "proposed",
        metadata: dict[str, Any] | None = None,
        created_at: str | None = None,
        feedback: dict[str, Any] | None = None,
        outcome: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Insert or update a case (deduplicated by deterministic case_id)."""
        case = build_case(
            incident,
            diagnosis,
            action_id=action_id,
            source=source,
            outcome_state=outcome_state,
            metadata=metadata,
            created_at=created_at,
            feedback=feedback,
            outcome=outcome,
        )
        with self._file_lock():
            cases = self._read_cases()
            existing = next((item for item in cases if item.get("case_id") == case["case_id"]), None)
            if existing is not None:
                # Keep the original creation time, action id and any earlier feedback.
                case["created_at"] = existing.get("created_at") or case["created_at"]
                if not case.get("action_id") and existing.get("action_id"):
                    case["action_id"] = existing["action_id"]
                old_outcome = existing.get("outcome") or {}
                merged_outcome = dict(old_outcome)
                merged_outcome.update(case.get("outcome") or {})
                # Do not regress a recorded feedback state with an initial "proposed".
                if old_outcome.get("state") not in (None, "", "proposed", "unknown"):
                    merged_outcome["state"] = old_outcome["state"]
                    for key in (
                        "executed", "verified", "execution_mode", "verification",
                        "approved_at", "rejected_at", "executed_at", "failed_at",
                        "verified_at", "last_feedback_at", "feedback_count",
                    ):
                        if key in old_outcome and old_outcome[key] not in (None, "", False):
                            merged_outcome[key] = old_outcome[key]
                case["outcome"] = merged_outcome
                old_feedback = existing.get("feedback") or {}
                if old_feedback:
                    case["feedback"] = {**old_feedback, **(case.get("feedback") or {})}
                    if old_feedback.get("history"):
                        case["feedback"]["history"] = old_feedback["history"]
                cases = [item for item in cases if item.get("case_id") != case["case_id"]]
            cases.append(case)
            self._write_cases(cases)
        return case

    # ``add_case`` is a readable alias for callers that just want to store a case.
    add_case = record_case

    def record_feedback(self, feedback: dict[str, Any]) -> dict[str, Any]:
        """Merge executor feedback into the matching case and persist it.

        The case is matched by ``case_id``, then ``action_id``, then
        ``incident_id``. Returns ``{"ok": False, "matched": 0}`` when no case is
        known yet (the script can then create a case from the action).
        """
        raw = dict(feedback or {})
        now = _clean_text(raw.get("recorded_at")) or utc_now()
        normalised = normalize_feedback(raw)
        case_id = _clean_text(normalised.get("case_id") or raw.get("case_id"))
        action_id = _clean_text(normalised.get("action_id") or raw.get("action_id"))
        incident_id = _clean_text(normalised.get("incident_id") or raw.get("incident_id"))
        normalised["recorded_at"] = now
        if case_id:
            normalised["case_id"] = case_id
        if action_id:
            normalised["action_id"] = action_id
        if incident_id:
            normalised["incident_id"] = incident_id

        with self._file_lock():
            cases = self._read_cases()
            index: int | None = None
            for i, case in enumerate(cases):
                if case_id and case.get("case_id") == case_id:
                    index = i
                    break
            if index is None and action_id:
                index = next(
                    (i for i, case in enumerate(cases) if case.get("action_id") == action_id),
                    None,
                )
            if index is None and incident_id:
                candidates = [
                    i
                    for i, case in enumerate(cases)
                    if (case.get("incident") or {}).get("incident_id") == incident_id
                ]
                if candidates:
                    candidates.sort(
                        key=lambda i: str(cases[i].get("updated_at") or ""), reverse=True
                    )
                    index = candidates[0]
            if index is None:
                return {
                    "ok": False,
                    "matched": 0,
                    "reason": "no_matching_case",
                    "incident_id": incident_id,
                    "action_id": action_id,
                    "case_id": case_id,
                }
            case = dict(cases[index])
            old_feedback = dict(case.get("feedback") or {})
            merged_feedback = {**old_feedback, **normalised}
            history = list(old_feedback.get("history") or [])
            history.append(
                {
                    "at": now,
                    "decision": normalised.get("decision", ""),
                    "actor": normalised.get("actor", ""),
                    "source": normalised.get("source", ""),
                    "note": normalised.get("note", normalised.get("decision_note", "")),
                }
            )
            merged_feedback["history"] = history[-20:]
            case["feedback"] = merged_feedback
            case["outcome"] = _merge_outcome(case.get("outcome") or {}, normalised, now)
            case["updated_at"] = now
            if action_id and not case.get("action_id"):
                case["action_id"] = action_id
            cases[index] = case
            self._write_cases(cases)
            audit = {
                "recorded_at": now,
                "case_id": case.get("case_id"),
                "incident_id": incident_id or (case.get("incident") or {}).get("incident_id", ""),
                "action_id": action_id or case.get("action_id", ""),
                "feedback": normalised,
                "outcome": case["outcome"],
            }
            try:
                self._append_feedback(audit)
            except OSError:
                # The case itself is persisted; a failed audit append is reported.
                audit["audit_error"] = "append_failed"
        return {
            "ok": True,
            "matched": 1,
            "case_id": case.get("case_id"),
            "incident_id": audit["incident_id"],
            "action_id": audit["action_id"],
            "outcome": case["outcome"],
            "feedback": case["feedback"],
            "audit": audit,
            "path": str(self.cases_path),
        }

    def get_case(self, *, case_id: str = "", incident_id: str = "", action_id: str = "") -> dict[str, Any] | None:
        for case in self._read_cases():
            if case_id and case.get("case_id") == case_id:
                return case
            if action_id and case.get("action_id") == action_id:
                return case
            if incident_id and (case.get("incident") or {}).get("incident_id") == incident_id:
                return case
        return None

    # -- retrieval -------------------------------------------------------
    def search(
        self,
        incident: dict[str, Any],
        *,
        top_k: int | None = None,
        min_score: float | None = None,
        exclude_incident_id: str = "",
    ) -> list[dict[str, Any]]:
        """Return up to ``top_k`` similar past cases with explainable scores."""
        cases = self._read_cases()
        if exclude_incident_id:
            cases = [
                case
                for case in cases
                if (case.get("incident") or {}).get("incident_id") != exclude_incident_id
            ]
        return rank_cases(
            incident,
            cases,
            top_k=top_k if top_k is not None else self.top_k,
            min_score=min_score if min_score is not None else self.min_score,
        )

    def retrieve_context(
        self,
        incident: dict[str, Any],
        *,
        top_k: int | None = None,
        max_chars: int | None = None,
    ) -> tuple[list[dict[str, Any]], str]:
        matches = self.search(incident, top_k=top_k)
        context = self.render_context(matches, max_chars=max_chars)
        return matches, context

    def render_context(
        self, matches: list[dict[str, Any]], *, max_chars: int | None = None
    ) -> str:
        """Render a bounded, clearly labelled 'similar past cases' prompt section."""
        if not matches:
            return ""
        limit = self.max_context_chars if max_chars is None else int(max_chars)
        header = (
            "SIMILAR PAST CASES (historical reference only - NOT live evidence and "
            "NOT runbook citations; verify everything with the current tools):"
        )
        blocks: list[str] = []
        for rank, match in enumerate(matches, 1):
            case = match.get("case") if isinstance(match.get("case"), dict) else match
            if not isinstance(case, dict):
                continue
            score = match.get("score")
            incident = case.get("incident") or {}
            diagnosis = case.get("diagnosis") or {}
            outcome = case.get("outcome") or {}
            feedback = case.get("feedback") or {}
            created = str(case.get("created_at") or "")[:10]
            workload = (
                incident.get("deployment")
                or incident.get("pvc")
                or incident.get("pod")
                or "workload?"
            )
            meta_bits = [
                f"[{created}]",
                str(incident.get("type") or "unknown"),
                f"{incident.get('namespace', 'unknown')}/{workload}",
            ]
            if incident.get("correlated") or int(incident.get("member_count") or 1) > 1:
                meta_bits.append(
                    f"correlated x{incident.get('member_count', 1)} "
                    f"alerts={','.join(incident.get('alertnames') or [])}"
                )
            elif incident.get("alertnames"):
                meta_bits.append(f"alert={','.join(incident.get('alertnames') or [])}")
            if score is not None:
                meta_bits.append(f"score={float(score):.2f}")
            lines: list[str] = [f"{rank}. " + " | ".join(meta_bits)]
            root_cause = _clean_text(diagnosis.get("root_cause"), 220)
            if root_cause:
                lines.append(f"   root cause: {root_cause}")
            actions = diagnosis.get("actions") or []
            structured = [
                action
                for action in actions
                if isinstance(action, dict) and action.get("operation")
            ]
            if structured:
                action = structured[0]
                params = json.dumps(action.get("params") or {}, ensure_ascii=False, sort_keys=True)
                lines.append(
                    f"   prior structured action: {action.get('operation')} "
                    f"namespace={action.get('namespace', '')} deployment={action.get('deployment', '')} "
                    f"params={params} (requires human approval; not executed by the agent)"
                )
            elif actions and isinstance(actions[0], dict):
                lines.append(f"   prior suggestion: {_clean_text(actions[0].get('action'), 160)}")
            outcome_state = str(outcome.get("state") or "unknown")
            outcome_bits = [outcome_state]
            if outcome.get("executed"):
                outcome_bits.append("executed=true")
            if outcome.get("verified") is not None:
                outcome_bits.append(f"verified={str(bool(outcome.get('verified'))).lower()}")
            if outcome.get("execution_mode"):
                outcome_bits.append(f"mode={outcome['execution_mode']}")
            if feedback.get("decision"):
                outcome_bits.append(f"feedback={feedback['decision']}")
            if feedback.get("actor"):
                outcome_bits.append(f"by={feedback['actor']}")
            if feedback.get("note") or feedback.get("decision_note"):
                outcome_bits.append(
                    f"note={_clean_text(feedback.get('note') or feedback.get('decision_note'), 100)}"
                )
            lines.append("   outcome/feedback: " + ", ".join(outcome_bits))
            citations = diagnosis.get("citations") or []
            if citations:
                lines.append("   prior citations: " + "; ".join(str(c) for c in citations[:3]))
            blocks.append("\n".join(lines))
        if not blocks:
            return ""
        selected: list[str] = [header]
        used = len(header)
        for block in blocks:
            if used + 1 + len(block) > limit:
                if len(selected) == 1:
                    # Even the first case does not fit: keep a bounded prefix.
                    selected.append(block[: max(0, limit - used - 24)].rstrip())
                    selected.append("... [similar-cases section truncated]")
                else:
                    selected.append("... [more similar cases omitted: section bounded]")
                break
            selected.append(block)
            used += 1 + len(block)
        text = "\n".join(selected)
        if len(text) > limit:
            text = text[: max(0, limit - 40)].rstrip() + "\n... [similar-cases section truncated]"
        return text


# ---------------------------------------------------------------------------
# ranking (module level, usable without a store)
# ---------------------------------------------------------------------------
def rank_cases(
    incident: dict[str, Any],
    cases: list[dict[str, Any]],
    *,
    top_k: int = DEFAULT_TOP_K,
    min_score: float = DEFAULT_MIN_SCORE,
) -> list[dict[str, Any]]:
    """Rank cases by deterministic TF-IDF cosine + structural boosts."""
    if not cases:
        return []
    query_tokens = tokenize(incident_text(incident))
    if not query_tokens:
        return []
    corpus_tokens = [tokenize(_case_incident_text(case)) for case in cases]
    n_docs = len(cases)
    doc_freq: Counter[str] = Counter()
    for tokens in corpus_tokens:
        doc_freq.update(set(tokens))

    def idf(term: str) -> float:
        return math.log((n_docs + 1) / (doc_freq.get(term, 0) + 1)) + 1.0

    query_counts = Counter(query_tokens)
    query_vec = {term: (1.0 + math.log(count)) * idf(term) for term, count in query_counts.items()}
    query_norm = math.sqrt(sum(value * value for value in query_vec.values())) or 1.0

    q_workload = infer_workload(incident)
    q_types = set(_incident_types(incident))
    q_alertnames = set(_alertnames(incident))

    scored: list[dict[str, Any]] = []
    for case, tokens in zip(cases, corpus_tokens):
        case_incident = case.get("incident") if isinstance(case.get("incident"), dict) else {}
        case_counts = Counter(tokens)
        dot = 0.0
        for term, q_weight in query_vec.items():
            count = case_counts.get(term)
            if count:
                dot += q_weight * (1.0 + math.log(count)) * idf(term)
        case_norm = math.sqrt(
            sum(((1.0 + math.log(count)) * idf(term)) ** 2 for term, count in case_counts.items())
        ) or 1.0
        cosine = max(0.0, min(1.0, dot / (query_norm * case_norm)))

        case_types = set(_incident_types(case_incident))
        type_match = 1.0 if (q_types and case_types and q_types & case_types) else 0.0
        case_alertnames = set(_alertnames(case_incident))
        union = q_alertnames | case_alertnames
        alertname_overlap = len(q_alertnames & case_alertnames) / len(union) if union else 0.0
        c_workload = infer_workload(case_incident)
        if q_workload.get("key") and q_workload.get("key") == c_workload.get("key"):
            workload_match = 1.0
        elif (
            q_workload.get("deployment")
            and q_workload.get("deployment") == c_workload.get("deployment")
        ):
            workload_match = 0.6
        else:
            workload_match = 0.0
        outcome_state = str((case.get("outcome") or {}).get("state") or "")
        feedback_bonus = FEEDBACK_BONUS if outcome_state in _ACTIVE_OUTCOMES else 0.0
        score = (
            WEIGHT_COSINE * cosine
            + WEIGHT_TYPE * type_match
            + WEIGHT_ALERTNAME * alertname_overlap
            + WEIGHT_WORKLOAD * workload_match
            + feedback_bonus
        )
        score = round(min(1.0, score), 4)
        if score < min_score:
            continue
        scored.append(
            {
                "case": case,
                "score": score,
                "reasons": {
                    "cosine": round(cosine, 4),
                    "type_match": type_match,
                    "alertname_overlap": round(alertname_overlap, 4),
                    "workload_match": workload_match,
                    "feedback_bonus": feedback_bonus,
                },
            }
        )
    # Newest first on ties: stable two-pass sort (created_at desc, then score desc).
    scored.sort(key=lambda item: str(item["case"].get("created_at") or ""), reverse=True)
    scored.sort(key=lambda item: (-float(item["score"]), -float(item["reasons"]["cosine"])))
    return scored[: max(1, int(top_k))]
