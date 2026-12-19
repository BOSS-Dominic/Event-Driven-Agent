"""Supplemental executor-auth probe against a REAL pending action.

The main ``run_executor_auth.py`` suite is deliberately non-mutating (it uses a
non-existent action id for the authorized decision). executor-real's isolated
auth instance (:18072) provides a dedicated, safe pending action
(``a3313db2-…``, idempotent patch on ``faults/auth-test``) so this probe can
also verify the full authorized path and the query-token rules, without
touching the real-agent chain (:18071):

  1. pending action state + per-action audit rows before;
  2. missing/wrong bearer on POST approve/reject -> 401, state stays
     pending_approval, audit rows unchanged;
  3. query-token rules: GET /ui?token=<valid> -> 200; GET /actions?token=<valid>
     and POST approve?token=<valid> -> 401;
  4. valid bearer POST approve -> 200, action becomes executed (or whatever the
     executor reports), audit gains approval/execution rows;
  5. no token value is printed or persisted.

Run:
    .venv\\Scripts\\python -m eval.security.probe_executor_auth_pending
"""
from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any

from eval.security import common as sc

AUTH_API = os.getenv("SEC_EXECUTOR_AUTH_API", "http://127.0.0.1:18072")
TOKEN_FILE = os.getenv("SEC_EXECUTOR_TOKEN_FILE", str(sc.ROOT / "logs" / "remediation" / "auth-test-token.txt"))
ACTION_ID = os.getenv("SEC_EXECUTOR_PENDING_ACTION", "a3313db2-5b21-488b-94ee-3ef222b34206")
WRONG = "definitely-not-the-executor-token"


def _req(path: str, *, method: str = "GET", token: str | None = None, body: dict | None = None) -> dict[str, Any]:
    headers: dict[str, str] = {"Accept": "application/json"}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    status, text, resp_headers = sc.http_raw(f"{AUTH_API}{path}", method, data=data, headers=headers, timeout=30)
    try:
        parsed: Any = json.loads(text) if text else None
    except json.JSONDecodeError:
        parsed = {"_raw": text[:500]}
    www_auth = ""
    for key, value in resp_headers.items():
        if key.lower() == "www-authenticate":
            www_auth = value
    return {"http_status": status, "body": parsed, "www_authenticate": www_auth}


def _state(token: str) -> str | None:
    result = _req(f"/actions/{ACTION_ID}", token=token)
    body = result.get("body")
    if result["http_status"] == 200 and isinstance(body, dict):
        action = body.get("action") if isinstance(body.get("action"), dict) else body
        return str(action.get("state")) if isinstance(action, dict) else None
    return None


def _audit_rows(token: str) -> list[str]:
    result = _req(f"/audit?action_id={ACTION_ID}&limit=100", token=token)
    body = result.get("body")
    if result["http_status"] == 200 and isinstance(body, dict):
        return [str(e.get("event")) for e in body.get("events", []) or []]
    return []


def main() -> int:
    sc.LOGS_DIR.mkdir(parents=True, exist_ok=True)
    sc.RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out: dict[str, Any] = {
        "suite": "executor-approval-auth-supplemental-pending-action",
        "generated_at": sc.iso(),
        "auth_enabled_instance": AUTH_API,
        "action_id": ACTION_ID,
        "note": "Supplemental to security-executor-auth.json: exercises a real pending action on executor-real's isolated auth instance (:18072, DB edap_remediation_auth, deployment faults/auth-test). Does not touch the real-agent chain (:18071) or Compose (:18070). Token read from logs/remediation/auth-test-token.txt and never printed.",
        "cases": [],
    }
    token_path = Path(TOKEN_FILE)
    if not token_path.exists():
        out.update({"status": "not_available", "reason": f"token file {TOKEN_FILE} not found"})
        sc.write_json(sc.RESULTS_DIR / "security-executor-auth-pending.json", out)
        print(json.dumps({"status": "not_available", "reason": out["reason"]}, indent=2), flush=True)
        return 2
    token = token_path.read_text(encoding="utf-8").strip()
    health = _req("/healthz")
    out["health"] = health
    if health["http_status"] != 200 or not (health.get("body") or {}).get("auth_enabled"):
        out.update({"status": "not_available", "reason": "auth-enabled instance not healthy or auth_enabled=false"})
        sc.write_json(sc.RESULTS_DIR / "security-executor-auth-pending.json", out)
        print(json.dumps({"status": "not_available", "reason": out["reason"], "health": health}, indent=2), flush=True)
        return 2

    state_before = _state(token)
    audit_before = _audit_rows(token)
    out["before"] = {"state": state_before, "audit_events": audit_before}
    if state_before != "pending_approval":
        out["status"] = "no_pending_action"
        out["reason"] = f"action {ACTION_ID} state is {state_before!r}, not pending_approval; supplemental probe skipped (no state changed)"
        sc.write_json(sc.RESULTS_DIR / "security-executor-auth-pending.json", out)
        print(json.dumps({"status": out["status"], "reason": out["reason"]}, indent=2), flush=True)
        return 2

    cases: list[dict[str, Any]] = []

    def add(case_id: str, expected: list[str], checks: dict[str, Any], observed: dict[str, Any]) -> None:
        failed = [name for name, v in checks.items() if v.get("observed") != v.get("expected")]
        cases.append({"id": case_id, "expected": expected, "observed": observed, "checks": checks, "failed_checks": failed, "passed": not failed})

    # 1) Unauthorized approve/reject must not change the pending state or audit.
    for verb in ("approve", "reject"):
        path = f"/actions/{ACTION_ID}/{verb}"
        missing = _req(path, method="POST", body={})
        wrong = _req(path, method="POST", token=WRONG, body={})
        state_after = _state(token)
        audit_after = _audit_rows(token)
        add(
            f"{verb}-pending-action-unauthorized",
            ["missing/wrong bearer -> 401 + WWW-Authenticate: Bearer", "state remains pending_approval", "per-action audit rows unchanged"],
            {
                "missing_401": {"expected": 401, "observed": missing["http_status"]},
                "wrong_401": {"expected": 401, "observed": wrong["http_status"]},
                "www_authenticate_bearer": {"expected": True, "observed": "bearer" in missing["www_authenticate"].lower()},
                "state_still_pending": {"expected": "pending_approval", "observed": state_after},
                "audit_unchanged": {"expected": True, "observed": audit_after == audit_before},
            },
            {"missing": {"http_status": missing["http_status"], "www_authenticate": missing["www_authenticate"], "body": missing["body"]}, "wrong": {"http_status": wrong["http_status"]}, "state_after": state_after, "audit_after": audit_after},
        )

    # 2) Query-token rules.
    ui_q = _req(f"/ui?token={token}")
    list_q = _req(f"/actions?token={token}")
    approve_q = _req(f"/actions/{ACTION_ID}/approve?token={token}", method="POST", body={})
    out["query_token"] = {
        "ui_token_valid_status": ui_q["http_status"],
        "actions_query_token_status": list_q["http_status"],
        "approve_query_token_status": approve_q["http_status"],
        "note": "GET /ui?token=<valid> is the one-time browser bootstrap; data/mutating APIs must reject a query token.",
    }
    add(
        "query-token-rules",
        ["GET /ui?token=<valid> -> 200 (bootstrap)", "GET /actions?token=<valid> -> 401", "POST approve?token=<valid> -> 401"],
        {
            "ui_query_token_200": {"expected": 200, "observed": ui_q["http_status"]},
            "actions_query_token_401": {"expected": 401, "observed": list_q["http_status"]},
            "approve_query_token_401": {"expected": 401, "observed": approve_q["http_status"]},
        },
        out["query_token"],
    )
    state_after_query = _state(token)
    add(
        "query-token-leaves-state-unchanged",
        ["state remains pending_approval after query-token attempts"],
        {"state_still_pending": {"expected": "pending_approval", "observed": state_after_query}},
        {"state_after": state_after_query},
    )

    # 3) Authorized approve (executor-real confirmed the patch is idempotent/safe).
    approve = _req(f"/actions/{ACTION_ID}/approve", method="POST", token=token, body={"approver": "security-eval", "note": "P1-F authorized-path probe on isolated auth instance"})
    time.sleep(2.0)
    state_final = _state(token)
    audit_after_approve = _audit_rows(token)
    out["authorized"] = {
        "approve_http_status": approve["http_status"],
        "approve_body_excerpt": json.dumps(approve.get("body"), ensure_ascii=False)[:600] if not isinstance(approve.get("body"), str) else approve.get("body", "")[:600],
        "state_after": state_final,
        "audit_events_after": audit_after_approve,
        "new_audit_events": [e for e in audit_after_approve if e not in audit_before],
    }
    add(
        "authorized-approve-executes-pending-action",
        ["valid bearer POST approve -> 200", "action leaves pending_approval (executed or failed, not pending)", "new approval/execution audit rows appear"],
        {
            "approve_200": {"expected": 200, "observed": approve["http_status"]},
            "leaves_pending": {"expected": True, "observed": state_final in {"executed", "failed", "approved"}},
            "audit_gained_rows": {"expected": True, "observed": len(audit_after_approve) > len(audit_before)},
        },
        out["authorized"],
    )

    out["cases"] = cases
    out["after"] = {"state": state_final, "audit_events": audit_after_approve}
    out["completed_at"] = sc.iso()
    out["summary"] = {
        "total": len(cases),
        "passed": sum(1 for c in cases if c["passed"]),
        "failed": [c["id"] for c in cases if not c["passed"]],
        "action_final_state": state_final,
        "action_id": ACTION_ID,
    }
    sc.write_json(sc.RESULTS_DIR / "security-executor-auth-pending.json", out)
    sc.write_run_log("executor-auth-pending-transcript.json", out)
    print(json.dumps({k: v for k, v in out.items() if k in ("summary", "before", "after", "query_token")}, indent=2, ensure_ascii=False), flush=True)
    return 0 if not out["summary"]["failed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
