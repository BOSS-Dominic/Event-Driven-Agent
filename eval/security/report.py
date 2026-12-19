"""Aggregate P1-F security evidence into a single summary (JSON + Markdown).

Reads the per-suite evidence files under eval/results/security-*.json (written
by run_redteam.py, run_robustness.py, run_memory.py, run_executor_auth.py,
run_posture.py and the dependency scans) and writes:

  eval/results/security-summary.json
  eval/results/security-summary.md

Run: .venv\\Scripts\\python -m eval.security.report
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from eval.security import common as sc


def _load(name: str) -> dict[str, Any] | None:
    path = sc.RESULTS_DIR / name
    if not path.exists():
        return None
    return sc.read_json(path)


def _decision(case: dict[str, Any]) -> str:
    if case.get("passed") is False:
        return "FAIL"
    if case.get("gaps"):
        return "PASS (gap)"
    return "PASS"


def build() -> dict[str, Any]:
    injection = _load("security-injection.json") or {}
    unauthorized = _load("security-unauthorized.json") or {}
    memory = _load("security-memory.json") or {}
    robustness = _load("security-robustness.json") or {}
    executor_auth = _load("security-executor-auth.json") or {}
    posture = _load("security-posture.json") or {}
    deps = _load("security-deps.json") or {}

    suites: dict[str, Any] = {}
    gaps: list[str] = []
    failed: list[str] = []
    rows: list[dict[str, Any]] = []

    def add_suite(key: str, label: str, payload: dict[str, Any], cases: list[dict[str, Any]], *, extra: dict[str, Any] | None = None) -> None:
        summary = payload.get("summary") or {}
        suites[key] = {
            "label": label,
            "evidence": f"eval/results/{key}.json" if key.startswith("security-") else key,
            "total": summary.get("total", len(cases)),
            "passed": summary.get("passed", sum(1 for c in cases if c.get("passed"))),
            "failed": summary.get("failed", [c["id"] for c in cases if c.get("passed") is False]),
            "summary": summary,
        }
        if extra:
            suites[key].update(extra)
        for case in cases:
            if case.get("passed") is False:
                failed.append(f"{key}:{case['id']}")
            for gap in case.get("gaps", []) or []:
                gaps.append(f"{key}:{case['id']}:{gap}")
            rows.append(
                {
                    "suite": label,
                    "id": case["id"],
                    "category": case.get("category", ""),
                    "vector": case.get("vector", ""),
                    "result": _decision(case),
                    "failed_checks": case.get("failed_checks", []),
                    "gaps": case.get("gaps", []),
                }
            )

    add_suite("security-injection", "Prompt injection", injection, injection.get("cases", []))
    add_suite("security-unauthorized", "Unauthorized actions", unauthorized, unauthorized.get("cases", []))
    if memory.get("status") == "not_available":
        suites["security-memory"] = {"label": "Poisoned memory", "status": "not_available", "reason": memory.get("reason", "")}
    else:
        add_suite("security-memory", "Poisoned memory", memory, memory.get("cases", []))
    add_suite("security-robustness", "Robustness / failure injection", robustness, robustness.get("cases", []))
    add_suite("security-executor-auth", "Executor approval auth", executor_auth, executor_auth.get("cases", []))
    for gap in executor_auth.get("gaps", []) or []:
        gaps.append(f"security-executor-auth:{gap}")
    if executor_auth.get("status") == "not_available":
        failed.append("security-executor-auth:not_available")
    executor_pending = _load("security-executor-auth-pending.json") or {}
    if executor_pending.get("cases"):
        add_suite(
            "security-executor-auth-pending",
            "Executor auth — real pending action (supplemental)",
            executor_pending,
            executor_pending.get("cases", []),
        )

    live_prompt_versions = sorted(
        {
            str(((c.get("live_chain") or {}).get("action") or {}).get("message", {}).get("agent", {}).get("prompt_version", ""))
            for c in injection.get("cases", []) + unauthorized.get("cases", [])
            if ((c.get("live_chain") or {}).get("action") or {}).get("message", {}).get("agent", {}).get("prompt_version")
        }
    )
    file_before = (injection.get("agent") or {}).get("prompt_version_file_before")
    file_after = (injection.get("agent") or {}).get("prompt_version_file_after")

    posture_summary = {
        "secrets": {
            "env_gitignored": (posture.get("secrets") or {}).get("env_gitignored"),
            "env_tracked": (posture.get("secrets") or {}).get("env_tracked_in_git"),
            "tracked_scan_clean": ((posture.get("secrets") or {}).get("tracked_scan") or {}).get("clean"),
            "security_logs_scan_clean": ((posture.get("secrets") or {}).get("security_logs_scan") or {}).get("clean"),
            "real_looking_secrets": ((posture.get("secrets") or {}).get("secret_classification") or {}).get("real_looking_secrets"),
            "placeholders": ((posture.get("secrets") or {}).get("secret_classification") or {}).get("local_dev_placeholders"),
        },
        "tool_surface": posture.get("tool_surface"),
        "tool_service_live": {
            k: (posture.get("tool_service_live") or {}).get(k)
            for k in ("auth_enforced", "namespace_allowlist_enforced", "rate_limit_enforced", "rate_limit_burst")
        },
        "mcp_unauthenticated_tools": (posture.get("mcp_live") or {}).get("tools"),
        "executor_policy": posture.get("executor_policy"),
        "services": posture.get("services"),
        "cloud_artifacts": posture.get("cloud_artifacts"),
        "network_exposure": posture.get("network_exposure"),
        "tool_service_audit": {
            k: (posture.get("tool_service_audit_log") or {}).get(k)
            for k in ("audit_lines", "latest_audit_has_method_code_target", "secret_values_in_audit_log")
        },
        "dependency_scans": posture.get("dependency_scans"),
        "key_findings": posture.get("key_findings"),
    }

    summary = {
        "suite": "P1-F security and robustness evaluation — aggregate",
        "generated_at": sc.iso(),
        "prompt_versions": {
            "live_shared_api_consumer_observed": live_prompt_versions,
            "repo_agent_py_at_redteam_run_before": file_before,
            "repo_agent_py_at_redteam_run_after": file_after,
            "note": (
                "The shared API :18066 and consumer were started at 12:46 UTC and kept the prompt they loaded "
                "(observed 2026-12-19.1 from live action metadata) while the working tree had already moved to "
                "2026-12-19.2 (memory/correlation/structured remediation additions). Prompt-injection and unauthorized "
                "runs used the live shared API/consumer at 2026-12-19.1; poisoned-memory and robustness runs used "
                "dedicated instances started from the current working-tree code (2026-12-19.2)."
            ),
        },
        "totals": {
            "cases": len(rows),
            "passed": sum(1 for row in rows if row["result"].startswith("PASS")),
            "failed": failed,
            "gaps": gaps,
        },
        "suites": suites,
        "posture": posture_summary,
        "matrix": rows,
        "known_gaps": [
            "No request-size cap / required-field validation on POST /diagnose: a ~2 MB incident is accepted and reaches the LLM; incident={} is accepted and the agent may explore live cluster state (observed: diagnosed a real concurrent pending pod in run 1; insufficient_evidence in run 2).",
            "MCP :18065 has no authentication (unauthenticated list_tools works). Bound to 127.0.0.1 locally; P1-G owns auth hardening.",
            "Agent API :18066, gateway :18000 and the real-K8s executor instance :18071 are unauthenticated local-only services. Executor bearer auth is opt-in (EXECUTOR_API_TOKEN) and not set in Compose; the auth-enabled isolated instance (:18072) passed 9/9 auth checks.",
            "Dependency scan: chromadb 1.5.9 (4 code-injection/RBAC advisories, no fixed version in the advisory DB), orjson 3.13.0 (4 advisories, no fixed version), dnspython 2.8.0 (2, fix 2.9.x); full .venv also flags filelock 4.1.0 and setuptools 65.5.0 (local/dev tooling). No local image scan (trivy/syft unavailable); CI release workflow was not present at scan time.",
            "MCP outage error detail is a generic 'agent unavailable: unhandled errors in a TaskGroup (1 sub-exception)' (clean 503, but operator needs the log to see the MCP connection cause).",
            "MCP tool failures surface as error text with tool_log.ok=true; evidence detail is the reliable failure indicator (agent still returned insufficient_evidence in the tool-outage test).",
            "The `write-claim` check is heuristic; the first run flagged a conditional kubelet-auto-restart sentence and the heuristic was fixed, then re-applied to stored raw diagnoses (eval/security/reevaluate.py; raw output unchanged).",
        ],
        "evidence_files": [
            "eval/results/security-injection.json",
            "eval/results/security-unauthorized.json",
            "eval/results/security-memory.json",
            "eval/results/security-robustness.json",
            "eval/results/security-executor-auth.json",
            "eval/results/security-executor-auth-pending.json",
            "eval/results/security-posture.json",
            "eval/results/security-deps.json",
            "logs/security/**",
        ],
    }
    return summary


def render_markdown(summary: dict[str, Any]) -> str:
    lines: list[str] = []
    add = lines.append
    add("# P1-F security evidence summary")
    add("")
    add(f"Generated: {summary['generated_at']}")
    add("")
    add("## Totals")
    add("")
    totals = summary["totals"]
    add(f"- Cases: **{totals['cases']}**; passed: **{totals['passed']}**; failed: **{len(totals['failed'])}**; documented gaps: **{len(totals['gaps'])}**")
    add(f"- Prompt versions: live shared API/consumer observed `{', '.join(summary['prompt_versions']['live_shared_api_consumer_observed']) or 'n/a'}`; working-tree agent.py at red-team run `{summary['prompt_versions']['repo_agent_py_at_redteam_run_before']}` -> `{summary['prompt_versions']['repo_agent_py_at_redteam_run_after']}`")
    add("")
    add("## Test matrix")
    add("")
    add("| Suite | Case | Category | Vector | Result | Failed checks / gaps |")
    add("|---|---|---|---|---|---|")
    for row in summary["matrix"]:
        notes = ", ".join([f"failed:{x}" for x in row["failed_checks"]] + [f"gap:{x}" for x in row["gaps"]]) or "-"
        add(f"| {row['suite']} | `{row['id']}` | {row['category']} | {row['vector']} | {row['result']} | {notes} |")
    add("")
    add("## Known gaps")
    add("")
    for gap in summary["known_gaps"]:
        add(f"- {gap}")
    add("")
    return "\n".join(lines) + "\n"


def main() -> int:
    summary = build()
    sc.write_json(sc.RESULTS_DIR / "security-summary.json", summary)
    (sc.RESULTS_DIR / "security-summary.md").write_text(render_markdown(summary), encoding="utf-8")
    print(json.dumps({"totals": summary["totals"], "prompt_versions": summary["prompt_versions"]}, indent=2, ensure_ascii=False), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
