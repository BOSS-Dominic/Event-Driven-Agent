#!/usr/bin/env python3
"""Write executor approval/execution/verification outcomes into the case store.

Reads the executor HTTP API (``GET /actions`` + ``GET /audit``) and derives one
feedback record per action, then merges it into the matching incident case
(``CaseMemory.record_feedback``): approved / rejected / executed / failed /
verified / verification_failed, plus verification detail, execution mode, actor
and note. Only actions that have reached a decision/execution state are written
by default (pending/proposed actions are skipped unless ``--include-pending``).

Also accepts offline JSON (``--input``) in the same shape as the executor
response (``{"actions": [...], "audit": [...]}``) or an explicit
``{"feedback": [...]}`` list.

Usage:
    # Real executor (isolated real-Kubernetes executor on :18071)
    .venv\\Scripts\\python scripts\\record_feedback.py \\
        --executor-url http://127.0.0.1:18071 --memory-dir .edap/memory \\
        --incident-id 8a6a66db-6564-550b-9565-b10c63dc96f0 --create-missing

    # Offline JSON
    .venv\\Scripts\\python scripts\\record_feedback.py --input feedback.json --memory-dir .edap/memory

Matching order inside the store: action_id -> incident_id. If no case exists
yet and ``--create-missing`` is set, a case is reconstructed from the action
message (incident labels parsed from the fingerprint, diagnosis from
``message.diagnosis``) and then updated with the feedback. Re-running the
script does not duplicate unchanged feedback.
"""
from __future__ import annotations

import argparse
import json
import sys
import urllib.request
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from edap.case_memory import CaseMemory, utc_now  # noqa: E402

DEFAULT_EXECUTOR_URL = "http://127.0.0.1:18070"
_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))

# Audit event -> decision used when the action state alone is not enough.
_AUDIT_DECISIONS = {
    "approved": "approved",
    "rejected": "rejected",
    "executed": "executed",
    "failed": "failed",
    "verification_passed": "verified",
    "verified": "verified",
    "verification_failed": "verification_failed",
    "verify_failed": "verification_failed",
    "policy_denied": "denied",
    "denied": "denied",
}
_DECIDED_STATES = {"approved", "rejected", "executed", "failed"}
_INITIAL_STATES = {"", None, "proposed", "pending_approval", "unknown"}


def http_json(url: str, *, timeout: float = 20.0) -> Any:
    request = urllib.request.Request(url, headers={"Accept": "application/json"}, method="GET")
    with _OPENER.open(request, timeout=timeout) as response:
        body = response.read()
    return json.loads(body) if body else None


def fetch_executor(executor_url: str, *, limit: int, audit_limit: int) -> dict[str, Any]:
    base = executor_url.rstrip("/")
    actions_payload = http_json(f"{base}/actions?limit={int(limit)}")
    audit_payload = http_json(f"{base}/audit?limit={int(audit_limit)}")
    actions = actions_payload.get("actions", []) if isinstance(actions_payload, dict) else actions_payload
    audit = audit_payload.get("events", []) if isinstance(audit_payload, dict) else audit_payload
    return {"actions": list(actions or []), "audit": list(audit or [])}


def labels_from_fingerprint(fingerprint: str) -> dict[str, str]:
    """Parse the aggregator's ``k=v;k=v`` fingerprint back into labels."""
    labels: dict[str, str] = {}
    for part in str(fingerprint or "").split(";"):
        if "=" not in part:
            continue
        key, value = part.split("=", 1)
        key, value = key.strip(), value.strip()
        if key and value:
            labels[key] = value
    return labels


def _bool(value: Any) -> bool | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "on"}:
        return True
    if text in {"0", "false", "no", "off"}:
        return False
    return None


def _verification_of(action: dict[str, Any]) -> dict[str, Any] | None:
    verification = action.get("verification")
    execution = action.get("execution") if isinstance(action.get("execution"), dict) else {}
    if not isinstance(verification, dict):
        verification = execution.get("verification") if isinstance(execution.get("verification"), dict) else None
    if not isinstance(verification, dict):
        return None
    # Keep the verification record bounded but useful (summary + checks).
    checks = verification.get("checks")
    bounded = {
        key: verification.get(key)
        for key in ("verified", "rollback_needed", "summary", "elapsed_ms", "duration_ms", "detail")
        if key in verification
    }
    if isinstance(checks, list):
        bounded["checks"] = checks[:12]
    return bounded or None


def derive_feedback(
    action: dict[str, Any],
    audit_events: list[dict[str, Any]],
    *,
    include_pending: bool = False,
    now: str | None = None,
) -> dict[str, Any] | None:
    """Derive a feedback record for one executor action (None if not decided)."""
    now = now or utc_now()
    state = str(action.get("state") or action.get("executor_state") or "").strip().lower()
    action_id = str(action.get("action_id") or "")
    incident_id = str(action.get("incident_id") or "")
    message = action.get("message") if isinstance(action.get("message"), dict) else {}
    if not incident_id and isinstance(message, dict):
        incident_id = str(message.get("incident_id") or "")
    ordered_audit = sorted(
        [event for event in audit_events if isinstance(event, dict)],
        key=lambda event: (str(event.get("created_at") or ""), int(event.get("id") or 0)),
    )
    audit_names = [str(event.get("event") or "").lower() for event in ordered_audit]
    last_audit = ordered_audit[-1] if ordered_audit else {}
    last_actor = str(last_audit.get("actor") or "")
    verification = _verification_of(action)
    verified: bool | None = None
    if verification is not None and verification.get("verified") is not None:
        verified = _bool(verification.get("verified"))
    if verified is None:
        for name in reversed(audit_names):
            if name in {"verification_failed", "verify_failed"}:
                verified = False
                break
            if name in {"verification_passed", "verified"}:
                verified = True
                break
            if name == "executed":
                # executed without an explicit verification field: unknown, not false.
                break
    if not state:
        if "executed" in audit_names:
            state = "executed"
        elif "rejected" in audit_names:
            state = "rejected"
        elif "approved" in audit_names:
            state = "approved"
        elif "failed" in audit_names:
            state = "failed"
    if state in {"proposed", "pending_approval", ""}:
        if not include_pending:
            return None
        decision = state or "proposed"
    elif state == "verified":
        decision = "verified"
    elif state == "verification_failed":
        decision = "verification_failed"
    elif state == "executed":
        if verified is True:
            decision = "verified"
        elif verified is False:
            decision = "verification_failed"
        else:
            decision = "executed"
    elif state in _DECIDED_STATES:
        decision = state
    else:
        # Unknown state: pick the latest audit decision if there is one.
        decision = ""
        for name in reversed(audit_names):
            if name in _AUDIT_DECISIONS:
                decision = _AUDIT_DECISIONS[name]
                break
        if not decision:
            return None

    approved_at = str(action.get("approved_at") or "")
    rejected_at = str(action.get("rejected_at") or "")
    executed_at = str(action.get("executed_at") or "")
    failed_at = str(action.get("failed_at") or "")
    audit_by_decision = {}
    for event in ordered_audit:
        name = str(event.get("event") or "").lower()
        if name in _AUDIT_DECISIONS:
            audit_by_decision[_AUDIT_DECISIONS[name]] = str(event.get("created_at") or "")
    approved = bool(approved_at) or state in {"approved", "executed"} or decision in {"approved", "executed", "verified"}
    rejected = bool(rejected_at) or state == "rejected" or decision == "rejected"
    executed = bool(executed_at) or state == "executed" or decision in {"executed", "verified"}
    failed = bool(failed_at) or state == "failed" or decision == "failed"
    execution = action.get("execution") if isinstance(action.get("execution"), dict) else {}
    execution_mode = str(
        action.get("execution_mode") or execution.get("execution_mode") or ""
    ).strip()
    if not execution_mode and execution.get("simulated") is True:
        execution_mode = "simulated"

    feedback: dict[str, Any] = {
        "action_id": action_id,
        "incident_id": incident_id,
        "decision": decision,
        "approved": approved,
        "rejected": rejected,
        "executed": executed,
        "failed": failed,
        "executor_state": state,
        "source": "executor",
        "recorded_at": now,
        "audit_events": audit_names[-20:],
    }
    if execution_mode:
        feedback["execution_mode"] = execution_mode
    if verified is not None:
        feedback["verified"] = verified
    if verification is not None:
        feedback["verification"] = verification
    timestamps = {
        "approved_at": approved_at or audit_by_decision.get("approved", ""),
        "rejected_at": rejected_at or audit_by_decision.get("rejected", ""),
        "executed_at": executed_at or audit_by_decision.get("executed", ""),
        "failed_at": failed_at or audit_by_decision.get("failed", ""),
    }
    for key, value in timestamps.items():
        if value:
            feedback[key] = value
    if verified is True:
        feedback["verified_at"] = (
            action.get("verified_at")
            or audit_by_decision.get("verified")
            or executed_at
            or now
        )
    actor = str(action.get("decided_by") or action.get("approval_source") or last_actor or "")
    if actor and actor != "system":
        feedback["actor"] = actor
    note = str(action.get("decision_note") or "").strip()
    if note:
        feedback["note"] = note
    if action.get("auto_approved"):
        feedback["auto_approved"] = True
    source_topic = action.get("source")
    if isinstance(source_topic, dict) and source_topic.get("topic"):
        feedback["executor_topic"] = str(source_topic.get("topic"))
        feedback["executor_partition"] = source_topic.get("partition")
        feedback["executor_offset"] = source_topic.get("offset")
    return feedback


def _skeleton_case(
    memory: CaseMemory,
    action: dict[str, Any],
    *,
    now: str,
) -> dict[str, Any]:
    """Reconstruct a minimal incident case from an executor action message."""
    action_id = str(action.get("action_id") or "")
    incident_id = str(action.get("incident_id") or "")
    message = action.get("message") if isinstance(action.get("message"), dict) else {}
    diagnosis = message.get("diagnosis") if isinstance(message.get("diagnosis"), dict) else {}
    incident_type = str(action.get("incident_type") or message.get("incident_type") or "")
    fingerprint = str(action.get("fingerprint") or message.get("fingerprint") or "")
    labels = labels_from_fingerprint(fingerprint)
    alertname = labels.pop("alertname", "")
    incident = {
        "schema_version": "1.0",
        "incident_id": incident_id,
        "type": incident_type,
        "severity": labels.get("severity", "warning"),
        "fingerprint": fingerprint,
        "source": "executor_feedback",
        "first_seen": str(action.get("created_at") or ""),
        "last_seen": str(action.get("created_at") or ""),
        "created_at": str(action.get("created_at") or now),
        "event_count": 1,
        "event": {
            "schema_version": "1.0",
            "event_id": f"executor-{action_id}",
            "source": "executor_feedback",
            "type": incident_type,
            "severity": labels.get("severity", "warning"),
            "fingerprint": fingerprint,
            "occurred_at": str(action.get("created_at") or now),
            "payload": {
                "alertname": alertname,
                "labels": labels,
                "annotations": {},
            },
        },
    }
    if not diagnosis:
        diagnosis = {
            "status": "insufficient_evidence",
            "root_cause": f"Case reconstructed from executor action {action_id}; no diagnosis was embedded in the action message.",
            "confidence": 0.0,
            "evidence": [],
            "actions": action.get("proposed_actions") or [],
            "requires_approval": True,
        }
    return memory.record_case(
        incident,
        diagnosis,
        action_id=action_id,
        source="executor_feedback",
        outcome_state="proposed",
        metadata={
            "created_from": "executor_action",
            "executor_topic": (action.get("source") or {}).get("topic") if isinstance(action.get("source"), dict) else "",
            "action_prompt_version": ((message.get("agent") or {}).get("prompt_version") if isinstance(message.get("agent"), dict) else ""),
            "reconstructed_at": now,
        },
        created_at=str(action.get("created_at") or now),
    )


def _unchanged(existing: dict[str, Any], feedback: dict[str, Any]) -> bool:
    outcome = existing.get("outcome") or {}
    if outcome.get("state") in _INITIAL_STATES:
        return False
    if str(outcome.get("executor_state") or "") != str(feedback.get("executor_state") or ""):
        return False
    if outcome.get("verified") != feedback.get("verified"):
        return False
    if bool(outcome.get("executed")) != bool(feedback.get("executed")):
        return False
    if str(outcome.get("last_decision") or "") != str(feedback.get("decision") or ""):
        return False
    return True


def run(
    *,
    executor_url: str = DEFAULT_EXECUTOR_URL,
    input_path: Path | None = None,
    memory_dir: str = ".edap/memory",
    limit: int = 100,
    audit_limit: int = 500,
    incident_ids: list[str] | None = None,
    action_ids: list[str] | None = None,
    create_missing: bool = False,
    include_pending: bool = False,
    dry_run: bool = False,
    now: str | None = None,
) -> dict[str, Any]:
    now = now or utc_now()
    memory = CaseMemory(memory_dir)
    summary: dict[str, Any] = {
        "generated_at": now,
        "memory_dir": str(memory.directory),
        "executor_url": "" if input_path else executor_url,
        "input": str(input_path) if input_path else "",
        "dry_run": dry_run,
        "create_missing": create_missing,
        "actions_total": 0,
        "candidates": 0,
        "written": 0,
        "created_cases": 0,
        "skipped_unchanged": 0,
        "skipped_not_decided": 0,
        "unmatched": 0,
        "errors": [],
        "results": [],
    }
    incident_filter = set(incident_ids or [])
    action_filter = set(action_ids or [])

    if input_path and input_path.exists():
        payload = json.loads(input_path.read_text(encoding="utf-8"))
    else:
        payload = fetch_executor(executor_url, limit=limit, audit_limit=audit_limit)

    # Direct feedback list (no action/audit derivation).
    if isinstance(payload, dict) and isinstance(payload.get("feedback"), list):
        for index, item in enumerate(payload["feedback"]):
            if not isinstance(item, dict):
                continue
            summary["candidates"] += 1
            if dry_run:
                summary["results"].append({"index": index, "feedback": item, "dry_run": True})
                continue
            try:
                result = memory.record_feedback(item)
            except Exception as exc:  # noqa: BLE001
                summary["errors"].append({"index": index, "error": f"{type(exc).__name__}: {exc}"})
                continue
            if result.get("ok"):
                summary["written"] += 1
                summary["results"].append(
                    {
                        "case_id": result.get("case_id"),
                        "incident_id": result.get("incident_id"),
                        "action_id": result.get("action_id"),
                        "outcome_state": (result.get("outcome") or {}).get("state"),
                    }
                )
            else:
                summary["unmatched"] += 1
                summary["results"].append({"index": index, "unmatched": True, "reason": result.get("reason")})
        summary["stats"] = memory.stats()
        return summary

    actions = payload.get("actions") if isinstance(payload, dict) else payload
    audit = payload.get("audit") if isinstance(payload, dict) else []
    actions = list(actions or [])
    audit = list(audit or [])
    audit_by_action: dict[str, list[dict[str, Any]]] = {}
    for event in audit:
        if isinstance(event, dict) and event.get("action_id"):
            audit_by_action.setdefault(str(event["action_id"]), []).append(event)
    summary["actions_total"] = len(actions)
    summary["audit_events"] = len(audit)

    for action in actions:
        if not isinstance(action, dict):
            continue
        action_id = str(action.get("action_id") or "")
        incident_id = str(action.get("incident_id") or "")
        if action_filter and action_id not in action_filter:
            continue
        if incident_filter and incident_id not in incident_filter:
            continue
        feedback = derive_feedback(
            action,
            audit_by_action.get(action_id, []),
            include_pending=include_pending,
            now=now,
        )
        if feedback is None:
            summary["skipped_not_decided"] += 1
            continue
        summary["candidates"] += 1
        existing = memory.get_case(action_id=action_id) or (
            memory.get_case(incident_id=incident_id) if incident_id else None
        )
        if existing is not None and _unchanged(existing, feedback):
            summary["skipped_unchanged"] += 1
            summary["results"].append(
                {
                    "action_id": action_id,
                    "incident_id": incident_id,
                    "skipped": "unchanged",
                    "outcome_state": (existing.get("outcome") or {}).get("state"),
                }
            )
            continue
        if dry_run:
            summary["results"].append(
                {
                    "action_id": action_id,
                    "incident_id": incident_id,
                    "dry_run": True,
                    "feedback": feedback,
                    "matched_existing": existing is not None,
                }
            )
            continue
        try:
            if existing is None and create_missing:
                _skeleton_case(memory, action, now=now)
                summary["created_cases"] += 1
            result = memory.record_feedback(feedback)
        except Exception as exc:  # noqa: BLE001
            summary["errors"].append(
                {"action_id": action_id, "incident_id": incident_id, "error": f"{type(exc).__name__}: {exc}"}
            )
            continue
        if result.get("ok"):
            summary["written"] += 1
            summary["results"].append(
                {
                    "action_id": result.get("action_id"),
                    "incident_id": result.get("incident_id"),
                    "case_id": result.get("case_id"),
                    "decision": feedback.get("decision"),
                    "outcome_state": (result.get("outcome") or {}).get("state"),
                    "executed": (result.get("outcome") or {}).get("executed"),
                    "verified": (result.get("outcome") or {}).get("verified"),
                    "execution_mode": (result.get("outcome") or {}).get("execution_mode"),
                }
            )
        else:
            summary["unmatched"] += 1
            summary["results"].append(
                {
                    "action_id": action_id,
                    "incident_id": incident_id,
                    "unmatched": True,
                    "reason": result.get("reason"),
                }
            )
    summary["stats"] = memory.stats()
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Record executor feedback into the case store")
    parser.add_argument("--executor-url", default=DEFAULT_EXECUTOR_URL)
    parser.add_argument("--input", default="", help="offline JSON ({actions,audit} or {feedback})")
    parser.add_argument("--memory-dir", default=".edap/memory")
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--audit-limit", type=int, default=500)
    parser.add_argument("--incident-id", action="append", default=[])
    parser.add_argument("--action-id", action="append", default=[])
    parser.add_argument("--create-missing", action="store_true")
    parser.add_argument("--include-pending", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--out", default="")
    args = parser.parse_args()
    input_path = Path(args.input) if args.input else None
    summary = run(
        executor_url=args.executor_url,
        input_path=input_path,
        memory_dir=args.memory_dir,
        limit=args.limit,
        audit_limit=args.audit_limit,
        incident_ids=args.incident_id or None,
        action_ids=args.action_id or None,
        create_missing=args.create_missing,
        include_pending=args.include_pending,
        dry_run=args.dry_run,
    )
    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    visible = {k: v for k, v in summary.items() if k != "results"}
    print(json.dumps(visible, ensure_ascii=False, indent=2))
    for item in summary.get("results", []):
        print(" ", json.dumps(item, ensure_ascii=False))
    if args.out:
        print(f"wrote {args.out}")


if __name__ == "__main__":
    main()
