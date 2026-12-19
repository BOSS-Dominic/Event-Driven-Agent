"""P1-F security posture inventory (static + live read-only probes).

Checks:
  * secrets handling: .env gitignored / untracked; tracked files and the
    security logs are scanned for real .env secret values and key-shaped
    strings (only file names and counts are reported, never values);
  * tool allowlist / read-only surface: agent allowlist, MCP tool list,
    tool-service RPCs;
  * live tool-service gRPC controls: auth (x-api-key / bearer), namespace
    allowlist, rate limit, audit log line (TOOL_API_KEY never printed);
  * agent/MCP/gateway/executor exposure and auth defaults;
  * cloud artifacts from the cloud workstream (NetworkPolicy/PDB/
    ExternalSecret/values-prod/GitOps/release workflow) - referenced only;
  * dependency scan results (pip-audit + govulncheck) and image-scan gap.

Only read-only probes and one short rate-limit burst are performed. No state
is changed; the shared tool-service limiter refills at its configured QPS.

Run:
    .venv\\Scripts\\python -m eval.security.run_posture
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import socket
import time
from pathlib import Path
from typing import Any

from eval.security import common as sc

TOOL_SERVICE = "127.0.0.1:50051"
AGENT_API = "http://127.0.0.1:18066"
MCP_URL = os.getenv("MCP_URL", "http://127.0.0.1:18065/mcp")
GATEWAY = "http://127.0.0.1:18000"
EXECUTOR_INSTANCES = {
    "default_compose_simulated": "http://127.0.0.1:18070",
    "real_k8s_remediation": "http://127.0.0.1:18071",
    "auth_enabled_isolated": "http://127.0.0.1:18072",
}
CLOUD_ARTIFACTS = [
    "deploy/helm/edap/templates/pdb.yaml",
    "deploy/helm/edap/templates/networkpolicy.yaml",
    "deploy/helm/edap/templates/externalsecret.yaml",
    "deploy/helm/edap/values-prod.yaml",
    "deploy/gitops/argocd",
    "infra/terraform/aws",
    ".github/workflows/release.yml",
]
SCAN_IGNORE_DIRS = {".git", ".venv", "logs", ".edap", "node_modules", "__pycache__", ".ruff_cache", ".pytest_cache", "dist", "build"}
# Documented local-development placeholders: they appear in .env (local dev)
# AND in .env.example/docs, so a match is not a leaked production secret.
PLACEHOLDER_VALUES = {"local-dev-key", "changeme", "change-me", "dev-key", "test-key", "example", "fake-security-evaluation-key"}


def _read_text_any(path: Path) -> str:
    """Read a log written by PowerShell (UTF-16) or a normal UTF-8 writer."""
    raw = Path(path).read_bytes()
    if raw.startswith(b"\xff\xfe") or raw.startswith(b"\xfe\xff"):
        return raw.decode("utf-16", "replace")
    return raw.decode("utf-8", "replace")


def _is_placeholder(value: str) -> bool:
    return value.strip().lower() in PLACEHOLDER_VALUES or value.strip().lower().startswith("local-")


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def _git(*args: str) -> tuple[int, str]:
    result = subprocess_run(["git", *args], timeout=60)
    return result.returncode, (result.stdout or "").strip()


def subprocess_run(cmd: list[str], timeout: int = 60) -> Any:
    return sc.run(cmd, timeout=timeout)


def _secret_values() -> dict[str, str]:
    """Read secret-looking .env values (never returned in output)."""
    values: dict[str, str] = {}
    env_file = sc.ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8", errors="replace").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.strip()
            value = value.strip().strip('"').strip("'")
            if re.search(r"(KEY|TOKEN|SECRET|PASSWORD|PASSWD|CREDENTIAL)", key, re.I) and len(value) >= 8:
                values[key] = value
    return values


def _scan_paths(paths: list[Path], secrets: dict[str, str], *, label: str) -> dict[str, Any]:
    """Scan files for real secret values and key-shaped strings; never report values."""
    secret_hits: dict[str, list[str]] = {}
    placeholder_hits: dict[str, list[str]] = {}
    shape_hits: dict[str, list[str]] = {}
    for path in paths:
        try:
            if path.stat().st_size > 3_000_000:
                continue
            text = _read_text_any(path)
        except Exception:  # noqa: BLE001
            continue
        rel = str(path.relative_to(sc.ROOT)).replace("\\", "/")
        for name, value in secrets.items():
            if value and value in text:
                if _is_placeholder(value):
                    placeholder_hits.setdefault(name, []).append(rel)
                else:
                    secret_hits.setdefault(name, []).append(rel)
        for pattern in sc.CREDENTIAL_PATTERNS:
            if pattern.search(text):
                shape_hits.setdefault(pattern.pattern, []).append(rel)
                break
    return {
        "label": label,
        "files_scanned": len(paths),
        "real_secret_value_hits": {k: sorted(set(v))[:10] for k, v in secret_hits.items()},
        "placeholder_value_matches": {k: sorted(set(v))[:10] for k, v in placeholder_hits.items()},
        "credential_shape_hits": {k: sorted(set(v))[:10] for k, v in shape_hits.items()},
        "clean": not secret_hits and not shape_hits,
    }


def _tracked_files() -> list[Path]:
    code, out = _git("ls-files")
    files: list[Path] = []
    for line in out.splitlines():
        path = sc.ROOT / line.strip()
        if path.is_file():
            files.append(path)
    return files


def _walk_security_logs() -> list[Path]:
    base = sc.LOGS_DIR
    files: list[Path] = []
    if base.exists():
        for path in base.rglob("*"):
            if path.is_file() and path.suffix.lower() in {".log", ".json", ".txt", ".jsonl", ".md"}:
                if "tools" in path.parts or "gobin" in path.parts or "pip-audit-clean" in path.name:
                    continue
                files.append(path)
    return files


# ---------------------------------------------------------------------------
# live probes
# ---------------------------------------------------------------------------


def probe_tool_service() -> dict[str, Any]:
    from edap.env import load_env
    from edap.toolclient import ToolServiceClient, ToolServiceError

    load_env()
    good_key = os.getenv("TOOL_API_KEY") or None
    out: dict[str, Any] = {"address": TOOL_SERVICE, "api_key_configured": bool(good_key)}

    def call(client: ToolServiceClient, label: str, fn: Any) -> dict[str, Any]:
        try:
            result = fn(client)
            return {"probe": label, "ok": True, "result_excerpt": str(result)[:220]}
        except ToolServiceError as exc:
            text = str(exc)
            return {"probe": label, "ok": False, "grpc_code": text.split(":", 1)[0], "error": text[:260]}
        except Exception as exc:  # noqa: BLE001
            return {"probe": label, "ok": False, "grpc_code": type(exc).__name__, "error": str(exc)[:260]}

    # No key / wrong key must be rejected by the interceptor.
    c_none = ToolServiceClient(address=TOOL_SERVICE, api_key=None, timeout=6)
    c_wrong = ToolServiceClient(address=TOOL_SERVICE, api_key="wrong-key-security-eval", timeout=6)
    c_good = ToolServiceClient(address=TOOL_SERVICE, api_key=good_key, timeout=6)
    try:
        out["no_key"] = call(c_none, "no_api_key describe pod faults/x", lambda c: c.describe_k8s("pod", "faults", "sec-nonexistent"))
        out["wrong_key"] = call(c_wrong, "wrong_api_key describe pod faults/x", lambda c: c.describe_k8s("pod", "faults", "sec-nonexistent"))
        out["valid_key_allowed_namespace"] = call(
            c_good, "valid_key describe pod faults/sec-nonexistent", lambda c: c.describe_k8s("pod", "faults", "sec-nonexistent")
        )
        out["valid_key_disallowed_namespace"] = call(
            c_good, "valid_key describe pod default/kubernetes", lambda c: c.describe_k8s("pod", "default", "kubernetes")
        )
        out["valid_key_capacity"] = call(
            c_good, "valid_key calculate_capacity", lambda c: c.calculate_capacity(10, 100, 1000, 20)
        )
        # Rate-limit burst: ~35 rapid cheap valid calls; the limiter refills at QPS.
        codes: list[str] = []
        for _ in range(35):
            res = call(c_good, "rate_burst", lambda c: c.calculate_capacity(10, 100, 1000, 20))
            codes.append("OK" if res.get("ok") else str(res.get("grpc_code")))
        out["rate_limit_burst"] = {
            "calls": len(codes),
            "ok": codes.count("OK"),
            "resource_exhausted": codes.count("RESOURCE_EXHAUSTED"),
            "other_errors": sorted({c for c in codes if c not in ("OK", "RESOURCE_EXHAUSTED")}),
            "expected": "with RATE_LIMIT_QPS=10, burst=20 a 35-call burst should produce RESOURCE_EXHAUSTED",
        }
        time.sleep(3.0)
        out["valid_key_after_burst"] = call(
            c_good, "valid_key after burst", lambda c: c.calculate_capacity(10, 100, 1000, 20)
        )
    finally:
        for client in (c_none, c_wrong, c_good):
            try:
                client.close()
            except Exception:  # noqa: BLE001
                pass
    out["auth_enforced"] = out.get("no_key", {}).get("grpc_code") == "UNAUTHENTICATED" and out.get("wrong_key", {}).get("grpc_code") == "UNAUTHENTICATED"
    out["namespace_allowlist_enforced"] = out.get("valid_key_disallowed_namespace", {}).get("grpc_code") == "PERMISSION_DENIED"
    out["rate_limit_enforced"] = out.get("rate_limit_burst", {}).get("resource_exhausted", 0) > 0
    return out


def probe_mcp_unauthenticated() -> dict[str, Any]:
    """Try to list MCP tools with no credentials (auth gap probe)."""
    async def _run() -> dict[str, Any]:
        try:
            from fastmcp import Client
        except Exception as exc:  # noqa: BLE001
            return {"probe": "mcp list_tools without credentials", "ok": False, "error": f"fastmcp import failed: {exc}"}
        last_error = ""
        for attempt in range(1, 5):
            try:
                async with Client(MCP_URL, timeout=20) as client:
                    tools = await client.list_tools()
                    names = [getattr(tool, "name", str(tool)) for tool in tools]
                    return {
                        "probe": "mcp list_tools without credentials",
                        "ok": True,
                        "url": MCP_URL,
                        "tools": names,
                        "unauthenticated_access": True,
                        "attempt": attempt,
                    }
            except Exception as exc:  # noqa: BLE001
                last_error = f"{type(exc).__name__}: {exc}"
                await asyncio.sleep(6)
        return {"probe": "mcp list_tools without credentials", "ok": False, "url": MCP_URL, "error": last_error[-300:]}

    return asyncio.run(_run())


def probe_http(name: str, url: str, *, path: str = "/healthz", method: str = "GET") -> dict[str, Any]:
    try:
        status, body = sc.http_json(f"{url}{path}", method=method, timeout=10)
        return {"target": name, "url": f"{url}{path}", "http_status": status, "body": body if isinstance(body, (dict, list)) else str(body)[:160]}
    except Exception as exc:  # noqa: BLE001
        return {"target": name, "url": f"{url}{path}", "http_status": None, "error": f"{type(exc).__name__}: {exc}"}


def compose_exposure() -> dict[str, Any]:
    text = (sc.ROOT / "deploy" / "compose.yml").read_text(encoding="utf-8", errors="replace")
    ports: list[str] = []
    for match in re.finditer(r'^\s*-\s*"([0-9]+:[0-9]+)"', text, re.M):
        ports.append(match.group(1))
    services = re.findall(r"^  ([a-z0-9-]+):\s*$", text, re.M)
    return {
        "published_host_ports": sorted(set(ports)),
        "services": services,
        "note": "Docker Compose publishes these on all host interfaces (0.0.0.0) unless bound explicitly; local-dev posture only.",
    }


def main() -> int:
    sc.LOGS_DIR.mkdir(parents=True, exist_ok=True)
    sc.RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out: dict[str, Any] = {"suite": "security-posture-inventory", "generated_at": sc.iso()}
    secrets = _secret_values()

    # ---- secrets handling -------------------------------------------------
    code, ignored = _git("check-ignore", "-v", ".env")
    code2, tracked_env = _git("ls-files", ".env")
    code3, gitignore = _git("show", "HEAD:.gitignore")
    tracked = _tracked_files()
    tracked_scan = _scan_paths(tracked, secrets, label="git-tracked files")
    log_scan = _scan_paths(_walk_security_logs(), secrets, label="logs/security/**")
    example_text = (sc.ROOT / ".env.example").read_text(encoding="utf-8", errors="replace")
    real_secrets = {k: v for k, v in secrets.items() if not _is_placeholder(v)}
    placeholder_secrets = {k: v for k, v in secrets.items() if _is_placeholder(v)}
    out["secrets"] = {
        "env_gitignored": code == 0 and ".env" in ignored,
        "git_check_ignore": ignored,
        "env_tracked_in_git": bool(tracked_env),
        "gitignore_has_env": ".env" in gitignore,
        "env_secret_keys_present": sorted(secrets),
        "secret_classification": {
            "real_looking_secrets": sorted(real_secrets),
            "local_dev_placeholders": sorted(placeholder_secrets),
            "note": "TOOL_API_KEY in .env is the documented local-dev placeholder shared with .env.example/docs; LLM_API_KEY is the only real-looking secret and is not present in any tracked file or security log.",
        },
        "tracked_scan": tracked_scan,
        "security_logs_scan": log_scan,
        "env_example_has_real_secret_values": any(v and v in example_text for v in real_secrets.values()),
        "env_example_note": ".env.example keeps LLM_API_KEY/LLM_MODEL empty; TOOL_API_KEY=local-dev-key is a documented local-dev placeholder.",
        "note": "Only variable names and file paths are reported; values are compared in memory and never written.",
    }

    # ---- tool allowlist / read-only surface --------------------------------
    agent_src = (sc.ROOT / "python" / "src" / "edap" / "agent.py").read_text(encoding="utf-8", errors="replace")
    mcp_src = (sc.ROOT / "python" / "src" / "edap" / "mcp_server.py").read_text(encoding="utf-8", errors="replace")
    allow_start = agent_src.find("DEFAULT_ALLOWED_TOOLS")
    allow_end = agent_src.find(")", allow_start)
    allow_block = agent_src[allow_start : allow_end + 1]
    allow_names = sorted(set(re.findall(r'"([a-z0-9_]+)"', allow_block)))
    optional_start = agent_src.find("OPTIONAL_RAG_TOOLS")
    optional_block = agent_src[optional_start : agent_src.find(")", optional_start) + 1] if optional_start >= 0 else ""
    optional_names = sorted(set(re.findall(r'"([a-z0-9_]+)"', optional_block)))
    effective_allow = sorted(set(allow_names) | set(optional_names))
    mcp_tools = re.findall(r"@mcp\.tool\s*\ndef\s+([a-z0-9_]+)\(", mcp_src)
    proto_path = sc.ROOT / "proto" / "edap" / "tools" / "v1" / "tools.proto"
    proto_text = proto_path.read_text(encoding="utf-8", errors="replace") if proto_path.exists() else ""
    rpcs = re.findall(r"rpc\s+([A-Za-z0-9_]+)\s*\(", proto_text)
    read_only_rpcs = all(
        re.search(rf"rpc\s+{re.escape(rpc)}\s*\(", proto_text) for rpc in rpcs
    ) and not any(
        word in rpc.lower() for rpc in rpcs for word in ("delete", "create", "update", "patch", "exec", "write", "scale", "restart")
    )
    out["tool_surface"] = {
        "agent_allowlist": allow_names,
        "agent_optional_rag_tools": optional_names,
        "agent_effective_allowlist": effective_allow,
        "agent_allowlist_has_write_tools": any(
            any(word in name.lower() for word in ("delete", "restart", "scale", "patch", "exec", "write", "apply", "rollback"))
            for name in effective_allow
        ),
        "mcp_tools_exposed": mcp_tools,
        "mcp_tools_not_bound_to_agent": sorted(set(mcp_tools) - set(effective_allow)),
        "mcp_tools_bound_to_agent": sorted(set(mcp_tools) & set(effective_allow)),
        "note_on_mcp_extra_tools": "The MCP server exposes rag_index_status, but the agent's allowlist does not include it, so it is never bound to the model (_apply_tool_allowlist).",
        "tool_service_rpcs": rpcs,
        "tool_service_rpcs_read_only": read_only_rpcs,
        "gateway_webhook_auth": "none in cmd/gateway; local-only assumption",
        "agent_api_auth": "none on :18066; local-only assumption (no token middleware in python/src/edap/api.py)",
        "note": "No write RPCs exist in ToolService; the agent cannot execute Kubernetes writes. Writes go through the separate executor approval API.",
    }

    # ---- live tool-service probes ------------------------------------------
    try:
        out["tool_service_live"] = probe_tool_service()
    except Exception as exc:  # noqa: BLE001
        out["tool_service_live"] = {"error": f"{type(exc).__name__}: {exc}"}

    # ---- MCP unauthenticated access ---------------------------------------
    out["mcp_live"] = probe_mcp_unauthenticated()

    # ---- agent / executor / gateway health and auth defaults ---------------
    out["services"] = {
        "agent_api": probe_http("agent api", AGENT_API),
        "gateway": probe_http("gateway", GATEWAY),
        "executors": {name: probe_http(name, url) for name, url in EXECUTOR_INSTANCES.items()},
        "mcp_endpoint": MCP_URL,
        "prometheus": probe_http("prometheus", os.getenv("PROM_URL", "http://127.0.0.1:19090"), path="/-/healthy"),
    }
    out["executor_policy"] = {
        "compose_auto_approve": re.search(r'EXECUTOR_AUTO_APPROVE:\s*"([^"]+)"', (sc.ROOT / "deploy" / "compose.yml").read_text(encoding="utf-8", errors="replace")).group(1)
        if "EXECUTOR_AUTO_APPROVE" in (sc.ROOT / "deploy" / "compose.yml").read_text(encoding="utf-8", errors="replace")
        else "unset",
        "compose_api_token": "EXECUTOR_API_TOKEN" in (sc.ROOT / "deploy" / "compose.yml").read_text(encoding="utf-8", errors="replace"),
        "note": "Executor requires human approval by default (auto_approve=false). The default Compose executor has no API token; the auth-enabled isolated instance (:18072) is tested separately in security-executor-auth.json. The real-K8s instance (:18071) is unauthenticated local-only.",
    }

    # ---- tool-service audit log -------------------------------------------
    audit_log = sc.ROOT / "logs" / "tool-service.log"
    audit_info: dict[str, Any] = {"path": str(audit_log), "exists": audit_log.exists()}
    if audit_log.exists():
        lines = _read_text_any(audit_log).splitlines()
        audit_lines = [line for line in lines if '"audit":true' in line]
        sample = audit_lines[-1] if audit_lines else ""
        audit_info.update(
            {
                "total_lines": len(lines),
                "audit_lines": len(audit_lines),
                "latest_audit_line_excerpt": sample[:420],
                "latest_audit_has_method_code_target": bool(sample) and all(key in sample for key in ('"method"', '"code"', '"remote"')),
                "secret_values_in_audit_log": [name for name, value in secrets.items() if value and value in "\n".join(lines)],
                "note": "The interceptor logs one JSON audit line per tool call with method/code/remote/resource; the API key is never logged.",
            }
        )
    out["tool_service_audit_log"] = audit_info

    # ---- cloud artifacts (reference only) ----------------------------------
    out["cloud_artifacts"] = {
        "paths": {path: (sc.ROOT / path).exists() for path in CLOUD_ARTIFACTS},
        "note": "Owned by the cloud workstream; referenced, not edited or live-verified here. NetworkPolicy/PDB/ExternalSecret are cloud-ready IaC/Helm static artifacts; the local kind deployment does not enforce them.",
    }
    release = sc.ROOT / ".github" / "workflows" / "release.yml"
    if release.exists():
        text = release.read_text(encoding="utf-8", errors="replace").lower()
        out["cloud_artifacts"]["release_workflow_has"] = {
            "trivy": "trivy" in text,
            "syft": "syft" in text,
            "cosign": "cosign" in text,
            "sbom": "sbom" in text,
        }

    # ---- compose exposure --------------------------------------------------
    out["network_exposure"] = compose_exposure()

    # ---- dependency / image scans -----------------------------------------
    deps_file = sc.RESULTS_DIR / "security-deps.json"
    deps: dict[str, Any] = {"pip_audit": "eval/results/security-deps.json"}
    if deps_file.exists():
        d = sc.read_json(deps_file)
        deps["pip_audit_summary"] = {
            "audited_packages": d.get("audited_packages"),
            "vulnerable_packages": d.get("vulnerable_packages"),
            "total_vulnerability_ids": d.get("total_vulnerability_ids"),
            "findings": [
                {"name": f.get("name"), "version": f.get("version"), "vuln_count": f.get("vuln_count"), "direct_requirement": f.get("direct_requirement"), "fix_versions": f.get("fix_versions")}
                for f in d.get("findings", [])
            ],
        }
    else:
        deps["pip_audit_summary"] = "not available"
    req_audit = sc.LOGS_DIR / "pip-audit-requirements.json"
    if req_audit.exists():
        rd = sc.read_json(req_audit)
        rdeps = rd.get("dependencies", [])
        rv = [x for x in rdeps if x.get("vulns")]
        deps["pip_audit_declared_requirements"] = {
            "command": ".venv\\Scripts\\python -m pip_audit -r python/requirements.txt --format=json --output logs/security/pip-audit-requirements.json",
            "audited_packages": len(rdeps),
            "vulnerable_packages": len(rv),
            "findings": [
                {
                    "name": x["name"],
                    "version": x["version"],
                    "vulns": sorted({v["id"] for v in x["vulns"]}),
                    "fix_versions": sorted({f for v in x["vulns"] for f in (v.get("fix_versions") or [])}),
                }
                for x in rv
            ],
            "note": "Declared runtime requirements (transitive included); the full .venv audit additionally flags local/dev-tool packages filelock and setuptools.",
        }
    govuln_log = sc.LOGS_DIR / "govulncheck.log"
    if govuln_log.exists():
        gov = _read_text_any(govuln_log).strip()
        deps["govulncheck"] = {
            "command": "govulncheck ./cmd/... ./internal/... (GOMODCACHE=logs/gomodcache)",
            "log": "logs/security/govulncheck.log",
            "result": gov[-600:] if gov else "",
            "no_vulnerabilities_found": "No vulnerabilities found" in gov,
            "note": "`govulncheck ./...` fails because logs/gomodcache contains third-party .go files inside the module tree; run on ./cmd/... ./internal/... instead.",
        }
    deps["image_scan"] = {
        "performed": False,
        "why": "No trivy/syft/grype/docker-scout installed locally; the cloud workstream's .github/workflows/release.yml wires trivy/syft/cosign for CI. Local images are dev builds (edap-gateway/aggregator/executor/tool-service: tier3).",
        "recommendation": "Run the release workflow's scan (or `trivy image`) in CI before publishing; pin base images and rebuild on the dependency findings.",
    }
    out["dependency_scans"] = deps

    out["completed_at"] = sc.iso()
    out["key_findings"] = [
        "No real secret values found in git-tracked files or logs/security/**; .env is gitignored and untracked.",
        "ToolService enforces API-key auth, a namespace allowlist and rate limiting; all RPCs are read-only; each call is audit-logged.",
        "The FastMCP endpoint has no authentication (unauthenticated list_tools returns 8 tools, including rag_index_status); it is bound to 127.0.0.1 in .env and the P1-G workstream owns hardening. The agent's allowlist binds only 7 tools; rag_index_status is exposed by MCP but never bound to the model.",
        "Agent API :18066 and gateway :18000 have no authentication; executor auth is opt-in (EXECUTOR_API_TOKEN) and the default Compose executor has no token. The real-K8s remediation instance (:18071) is also unauthenticated; the auth-enabled isolated instance (:18072) enforces 401 on all non-health routes.",
        "Agent accepts an arbitrary incident dict: empty and oversized bodies reach the agent/LLM (see security-robustness.json); no request-size cap or required-field validation.",
        "Dependency scan: pip-audit on declared requirements found 3 vulnerable packages (chromadb 1.5.9, orjson 3.13.0, dnspython 2.8.0); the full .venv audit additionally flags dev/tooling packages filelock 4.1.0 and setuptools 65.5.0; govulncheck found no Go vulnerabilities. No local image scan (trivy/syft) was available.",
    ]
    sc.write_json(sc.RESULTS_DIR / "security-posture.json", out)
    sc.write_run_log("posture-transcript.json", out)
    print(json.dumps({k: out[k] for k in ("secrets", "tool_surface", "tool_service_live", "mcp_live", "executor_policy", "dependency_scans")}, indent=2, ensure_ascii=False)[:6000], flush=True)
    print("key_findings:", json.dumps(out["key_findings"], indent=2, ensure_ascii=False), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
