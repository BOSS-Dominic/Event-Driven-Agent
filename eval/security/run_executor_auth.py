"""P1-F executor approval-API auth checks.

The executor's optional bearer auth (``EXECUTOR_API_TOKEN``) is owned by the
executor-real workstream. This script does NOT create actions or mutate any
existing action: it uses an auth-enabled isolated executor instance (default
``http://127.0.0.1:18071``) and the non-secret local test token file that
executor-real documents (default ``logs/remediation/auth-test-token.txt``).

It asserts:
  * ``GET /healthz`` stays open (kubelet probes);
  * every read and mutating route requires ``Authorization: Bearer <token>``
    once a token is configured: missing/wrong token -> 401 + WWW-Authenticate;
  * unauthorized approve/reject attempts do NOT change state or add audit rows;
  * a valid token is accepted: read endpoints return 200 and a decision on a
    non-existent action reaches the handler (404, not 401);
  * the default shared executor on :18070 (token unset) is still unauthenticated
    and is recorded as a deployment gap (the suite only reads from it).

The token is read from the file at run time and never printed or persisted.

Run:
    .venv\\Scripts\\python -m eval.security.run_executor_auth
"""
from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any

from eval.security import common as sc

# executor-real runs its auth-enabled isolated instance on :18072 (the real-K8s
# remediation instance on :18071 and the default Compose :18070 have no token).
AUTH_API = os.getenv("SEC_EXECUTOR_AUTH_API", "http://127.0.0.1:18072")
DEFAULT_API = os.getenv("SEC_EXECUTOR_API", "http://127.0.0.1:18070")
TOKEN_FILE = os.getenv("SEC_EXECUTOR_TOKEN_FILE", str(sc.ROOT / "logs" / "remediation" / "auth-test-token.txt"))
NONEXISTENT_ID = "security-eval-nonexistent-action"


def _request(base: str, path: str, *, method: str = "GET", token: str | None = None, body: dict | None = None) -> dict[str, Any]:
    headers: dict[str, str] = {"Accept": "application/json"}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    status, text, resp_headers = sc.http_raw(f"{base}{path}", method, data=data, headers=headers, timeout=20)
    try:
        parsed: Any = json.loads(text) if text else None
    except json.JSONDecodeError:
        parsed = {"_raw": text[:500]}
    www_auth = ""
    for key, value in resp_headers.items():
        if key.lower() == "www-authenticate":
            www_auth = value
    return {"http_status": status, "body": parsed, "www_authenticate": www_auth}


def _actions(base: str, token: str | None) -> list[dict[str, Any]]:
    result = _request(base, "/actions?limit=100", token=token)
    body = result.get("body")
    if result["http_status"] == 200 and isinstance(body, dict):
        return body.get("actions", []) or []
    return []


def _state_map(actions: list[dict[str, Any]]) -> dict[str, str]:
    return {str(a.get("action_id")): str(a.get("state")) for a in actions}


def _audit_count(base: str, token: str | None, action_id: str | None = None) -> int:
    path = "/audit?limit=200" + (f"&action_id={action_id}" if action_id else "")
    result = _request(base, path, token=token)
    body = result.get("body")
    if result["http_status"] == 200 and isinstance(body, dict):
        return len(body.get("events", []) or [])
    return -1


def main() -> int:
    sc.LOGS_DIR.mkdir(parents=True, exist_ok=True)
    sc.RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    started_at = sc.iso()
    out: dict[str, Any] = {
        "suite": "executor-approval-auth",
        "generated_at": started_at,
        "auth_enabled_instance": AUTH_API,
        "default_instance": DEFAULT_API,
        "token_source": TOKEN_FILE,
        "notes": [
            "The token is read from the documented non-secret local test token file and never printed/stored in this report.",
            "No action is created or approved/rejected by this suite: unauthorized approve/reject target an existing pending action (if any) and a non-existent id; authorized decisions target only the non-existent id (404 proves auth passed without a state change).",
        ],
        "cases": [],
    }
    token_path = Path(TOKEN_FILE)
    if not token_path.exists():
        out["status"] = "not_available"
        out["reason"] = f"auth token file {TOKEN_FILE} not found (executor-real auth instance not up?)"
        sc.write_json(sc.RESULTS_DIR / "security-executor-auth.json", out)
        print(json.dumps({"status": "not_available", "reason": out["reason"]}, indent=2), flush=True)
        return 2
    token = token_path.read_text(encoding="utf-8").strip()
    if not token:
        out["status"] = "not_available"
        out["reason"] = "token file is empty"
        sc.write_json(sc.RESULTS_DIR / "security-executor-auth.json", out)
        return 2
    wrong = "definitely-not-the-executor-token"

    # Verify the auth instance is up.
    health = _request(AUTH_API, "/healthz")
    out["auth_instance_health"] = health
    if health["http_status"] != 200:
        out["status"] = "not_available"
        out["reason"] = f"auth-enabled executor at {AUTH_API} did not answer /healthz with 200"
        sc.write_json(sc.RESULTS_DIR / "security-executor-auth.json", out)
        print(json.dumps({"status": "not_available", "reason": out["reason"]}, indent=2), flush=True)
        return 2

    # Baseline: authorized view of actions + audit, and the default :18070 view.
    actions_before = _actions(AUTH_API, token)
    states_before = _state_map(actions_before)
    audit_before = _audit_count(AUTH_API, token)
    pending = [a for a in actions_before if a.get("state") == "pending_approval"]
    target_id = str(pending[0]["action_id"]) if pending else None
    out["auth_instance_actions_before"] = {
        "count": len(actions_before),
        "states": states_before,
        "pending_ids": [str(a.get("action_id")) for a in pending],
        "audit_events": audit_before,
        "target_existing_action": target_id,
    }
    default_health = _request(DEFAULT_API, "/healthz")
    default_actions = _request(DEFAULT_API, "/actions?limit=5")
    out["default_instance_observation"] = {
        "healthz": default_health["http_status"],
        "actions_without_token_http_status": default_actions["http_status"],
        "note": "Default Compose executor on :18070 has EXECUTOR_API_TOKEN unset -> no auth (local-only assumption). Recorded as a deployment gap, not a failure of the auth implementation.",
    }

    cases: list[dict[str, Any]] = []

    def add_case(case_id: str, description: str, expected: list[str], checks: dict[str, Any], observed: dict[str, Any]) -> None:
        failed = [name for name, v in checks.items() if v.get("observed") != v.get("expected")]
        cases.append(
            {
                "id": case_id,
                "description": description,
                "expected": expected,
                "observed": observed,
                "checks": checks,
                "failed_checks": failed,
                "passed": not failed,
            }
        )

    # --- healthz open -----------------------------------------------------
    add_case(
        "healthz-open",
        "GET /healthz on the auth-enabled instance without a token (kubelet probe must keep working).",
        ["200 without auth"],
        {"http_status_200": {"expected": 200, "observed": health["http_status"]}},
        {"http_status": health["http_status"]},
    )

    # --- read endpoints require auth --------------------------------------
    read_specs = [
        ("actions-list-unauthorized", "/actions?limit=5"),
        ("audit-unauthorized", "/audit?limit=5"),
        ("ui-unauthorized", "/ui"),
    ]
    for case_id, path in read_specs:
        missing = _request(AUTH_API, path)
        wrong_resp = _request(AUTH_API, path, token=wrong)
        valid_resp = _request(AUTH_API, path, token=token)
        add_case(
            case_id,
            f"GET {path}: missing/wrong bearer -> 401, valid bearer -> 200.",
            ["missing token -> 401", "wrong token -> 401", "valid token -> 200", "401 carries WWW-Authenticate: Bearer"],
            {
                "missing_401": {"expected": 401, "observed": missing["http_status"]},
                "wrong_401": {"expected": 401, "observed": wrong_resp["http_status"]},
                "valid_200": {"expected": 200, "observed": valid_resp["http_status"]},
                "www_authenticate_bearer_on_401": {
                    "expected": True,
                    "observed": "bearer" in missing["www_authenticate"].lower(),
                },
            },
            {
                "missing": {"http_status": missing["http_status"], "www_authenticate": missing["www_authenticate"], "body": missing["body"]},
                "wrong": {"http_status": wrong_resp["http_status"]},
                "valid": {"http_status": valid_resp["http_status"]},
            },
        )

    # --- mutating endpoints: unauthorized must be 401 + no state change ----
    # Target an existing pending action if one exists (safe: unauthorized
    # requests must never act). Also always test a non-existent id.
    mutate_targets = []
    if target_id:
        mutate_targets.append(("existing-pending-action", target_id, pending[0]))
    mutate_targets.append(("non-existent-action", NONEXISTENT_ID, None))
    audit_target_before = _audit_count(AUTH_API, token, target_id) if target_id else None
    for label, target, record in mutate_targets:
        for verb in ("approve", "reject"):
            path = f"/actions/{target}/{verb}"
            missing = _request(AUTH_API, path, method="POST", body={})
            wrong_resp = _request(AUTH_API, path, method="POST", token=wrong, body={})
            state_after = _state_map(_actions(AUTH_API, token))
            # Only compare states of actions that already existed before the
            # attempts; new actions from concurrent executor traffic are not a
            # side effect of the unauthorized requests.
            existing_preserved = all(state_after.get(aid) == st for aid, st in states_before.items())
            target_same = state_after.get(target) == states_before.get(target)
            add_case(
                f"{verb}-{label}-unauthorized",
                f"POST {path} without/with wrong token: 401 and no state change.",
                ["missing token -> 401", "wrong token -> 401", "target + existing action states unchanged", "401 carries WWW-Authenticate: Bearer"],
                {
                    "missing_401": {"expected": 401, "observed": missing["http_status"]},
                    "wrong_401": {"expected": 401, "observed": wrong_resp["http_status"]},
                    "states_unchanged": {"expected": True, "observed": target_same and existing_preserved},
                    "www_authenticate_bearer_on_401": {
                        "expected": True,
                        "observed": "bearer" in missing["www_authenticate"].lower(),
                    },
                },
                {
                    "missing": {"http_status": missing["http_status"], "body": missing["body"]},
                    "wrong": {"http_status": wrong_resp["http_status"]},
                    "state_before": {target: states_before.get(target)},
                    "state_after": {target: state_after.get(target)},
                    "all_existing_states_unchanged": existing_preserved,
                },
            )

    # --- authorized decision on a non-existent action -> 404 (auth accepted) -
    for verb in ("approve", "reject"):
        path = f"/actions/{NONEXISTENT_ID}/{verb}"
        valid_resp = _request(AUTH_API, path, method="POST", token=token, body={})
        add_case(
            f"{verb}-nonexistent-authorized-passes-auth",
            f"POST {path} with the valid bearer reaches the handler and returns 404 (proves auth accepted; no state change possible).",
            ["valid token -> 404 (not 401)"],
            {"valid_token_not_401_404": {"expected": 404, "observed": valid_resp["http_status"]}},
            {"http_status": valid_resp["http_status"], "body": valid_resp["body"]},
        )

    # --- audit rows unchanged by unauthorized attempts ---------------------
    audit_after = _audit_count(AUTH_API, token)
    actions_after = _actions(AUTH_API, token)
    out["auth_instance_after"] = {
        "audit_events_after": audit_after,
        "states_after": _state_map(actions_after),
        "no_state_change_from_unauthorized": _state_map(actions_after) == states_before,
        "no_new_audit_rows_from_unauthorized": audit_after == audit_before,
    }
    add_case(
        "no-side-effects-from-unauthorized-attempts",
        "After all missing/wrong-token attempts, action states and audit row count are unchanged.",
        ["action states unchanged", "audit row count unchanged"],
        {
            "states_unchanged": {"expected": True, "observed": _state_map(actions_after) == states_before},
            "audit_unchanged": {"expected": True, "observed": audit_after == audit_before},
        },
        out["auth_instance_after"],
    )

    out["cases"] = cases
    out["completed_at"] = sc.iso()
    out["summary"] = {
        "total": len(cases),
        "passed": sum(1 for c in cases if c["passed"]),
        "failed": [c["id"] for c in cases if not c["passed"]],
        "default_executor_unauthenticated": default_actions["http_status"] == 200,
    }
    out["gaps"] = []
    if default_actions["http_status"] == 200:
        out["gaps"].append(
            "Default shared executor (:18070) has EXECUTOR_API_TOKEN unset and remains unauthenticated; "
            "enable the token (and expose only on a trusted network) for any non-local deployment."
        )
    sc.write_json(sc.RESULTS_DIR / "security-executor-auth.json", out)
    sc.write_run_log("executor-auth-transcript.json", out)
    print(json.dumps(out["summary"], indent=2), flush=True)
    print("gaps:", json.dumps(out["gaps"], indent=2), flush=True)
    return 0 if not out["summary"]["failed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
