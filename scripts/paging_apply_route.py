#!/usr/bin/env python3
"""Apply (or roll back) the P1 Alertmanager paging route safely.

What it does
------------
1. Backs up the live Alertmanager secret and the rendered config to
   ``logs/paging/backup/`` (the live Alertmanager is managed by the Prometheus
   Operator; the Helm chart renders ``alertmanager.config`` into the secret
   ``alertmanager-monitoring-kube-prometheus-alertmanager``).
2. Builds the new ``alertmanager.yaml`` from the *current* live config by
   inserting exactly two blocks, leaving the existing ``*Fault -> webhook``
   route, the ``null`` fallback, receivers, inhibit rules and templates intact:
     route:    - matchers: [alertname=~"Platform.*|Kafka.*|SLO.*"] receiver: paging
     receiver: paging -> http://host.docker.internal:19095/webhook (send_resolved)
3. Validates the proposed config with ``amtool check-config`` and tests every
   alert-name route with ``amtool config routes test`` *before* touching the
   live secret (piped to the Alertmanager pod's ``/dev/stdin``; the pod root fs
   is read-only, so nothing is written there).
4. Patches the secret, waits for Alertmanager to reload (config-reloader sidecar),
   re-runs the config check and route tests against the live config, and verifies
   the fault chain is unchanged.  If any post-apply check fails, it restores the
   backup automatically.
5. Verifies ``deploy/helm/kube-prometheus-stack-values.yaml`` carries the same
   paging route/receiver so a future ``helm upgrade`` is consistent.

The same route is also in the Helm values file: the live patch is a stop-gap
until the next chart upgrade, which regenerates the secret from values.

Usage:
    python scripts/paging_apply_route.py --dry-run    # backup + validate only
    python scripts/paging_apply_route.py              # apply + verify
    python scripts/paging_apply_route.py --rollback   # restore the backup

Evidence: ``eval/results/slo-paging-route.json`` (default ``--out``), backup and
diff under ``logs/paging/``.
"""
from __future__ import annotations

import argparse
import base64
import difflib
import hashlib
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
NAMESPACE = "monitoring"
SECRET = "alertmanager-monitoring-kube-prometheus-alertmanager"
POD = "alertmanager-monitoring-kube-prometheus-alertmanager-0"
CONTAINER = "alertmanager"
AM_URL = "http://127.0.0.1:19093"
VALUES_FILE = REPO_ROOT / "deploy" / "helm" / "kube-prometheus-stack-values.yaml"
BACKUP_DIR = REPO_ROOT / "logs" / "paging" / "backup"
DEFAULT_OUT = REPO_ROOT / "eval" / "results" / "slo-paging-route.json"

FAULT_MATCHER = (
    'alertname=~"KubePodPendingFault|KubePodCrashLoopFault|KubePodImagePullFault|KubePodOOMKilledFault|'
    'KubePVCPendingFault|KubeKafkaConsumerLagFault|KubeHTTP5xxFault|VLLMTTFTDegradation"'
)
PAGING_MATCHER = 'alertname=~"Platform.*|Kafka.*|SLO.*"'
PAGING_URL = "http://host.docker.internal:19095/webhook"

WEBHOOK_RECEIVER_BLOCK = (
    "- name: webhook\n"
    "  webhook_configs:\n"
    "  - send_resolved: true\n"
    "    url: http://host.docker.internal:18000/webhook\n"
)
PAGING_RECEIVER_BLOCK = (
    "- name: paging\n"
    "  webhook_configs:\n"
    "  - send_resolved: true\n"
    f"    url: {PAGING_URL}\n"
)
FAULT_ROUTE_BLOCK = (
    "  - matchers:\n"
    f"    - {FAULT_MATCHER}\n"
    "    receiver: webhook\n"
)
PAGING_ROUTE_BLOCK = (
    "  - matchers:\n"
    f"    - {PAGING_MATCHER}\n"
    "    receiver: paging\n"
)

# Every alert name that exists in the three rule files plus the SLO rules, and
# where it must route.  This is the safety net for "the fault chain is intact
# and Platform*/Kafka*/SLO* page the sink, everything else falls to null".
EXPECTED_ROUTES = [
    # fault chain -> gateway webhook (unchanged; alerts/k8s-fault-rules.yaml)
    ("KubePodPendingFault", "webhook"),
    ("KubePodCrashLoopFault", "webhook"),
    ("KubePodImagePullFault", "webhook"),
    ("KubePodOOMKilledFault", "webhook"),
    ("KubePVCPendingFault", "webhook"),
    ("KubeKafkaConsumerLagFault", "webhook"),
    ("KubeHTTP5xxFault", "webhook"),
    ("VLLMTTFTDegradation", "webhook"),
    # platform -> paging (alerts/platform-rules.yaml)
    ("PlatformGatewayWebhook5xx", "paging"),
    ("PlatformAggregatorDLQGrowth", "paging"),
    ("PlatformAggregatorRetryErrors", "paging"),
    ("PlatformAggregatorStalled", "paging"),
    ("PlatformLagExporterDown", "paging"),
    ("PlatformAgentExecutorConsumerDown", "paging"),
    # kafka runtime -> paging (alerts/tier3-kafka-runtime.yaml)
    ("KafkaExporterDown", "paging"),
    ("KafkaBrokerNoActiveBrokers", "paging"),
    ("KafkaUnderReplicatedPartitions", "paging"),
    ("KafkaTopicPartitionOffline", "paging"),
    ("KafkaConsumerGroupLagHigh", "paging"),
    # SLO burn alerts -> paging (alerts/slo-rules.yaml)
    ("SLOGatewayWebhookAvailabilityFastBurn", "paging"),
    ("SLOGatewayWebhookAvailabilitySlowBurn", "paging"),
    ("SLOAggregatorSettleHealthFastBurn", "paging"),
    ("SLOAggregatorSettleHealthSlowBurn", "paging"),
    ("SLOKafkaBrokerAvailabilityFastBurn", "paging"),
    ("SLOKafkaBrokerAvailabilitySlowBurn", "paging"),
    ("SLOConsumerPresenceFastBurn", "paging"),
    ("SLOConsumerPresenceSlowBurn", "paging"),
    ("SLOConsumerLagFreshnessFastBurn", "paging"),
    ("SLOConsumerLagFreshnessSlowBurn", "paging"),
    ("SLODependencyScrapeAvailabilityFastBurn", "paging"),
    ("SLODependencyScrapeAvailabilitySlowBurn", "paging"),
    # everything else -> null fallback
    ("TargetDown", "null"),
    ("Watchdog", "null"),
    ("CPUThrottlingHigh", "null"),
    ("SomeRandomAlert", "null"),
]

_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def kubectl(*args: str, input_text: str | None = None, timeout: int = 60) -> tuple[int, str, str]:
    proc = subprocess.run(
        ["kubectl", *args],
        input=input_text,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
    )
    return proc.returncode, proc.stdout, proc.stderr


def am_get(path: str, timeout: int = 20) -> dict:
    with _OPENER.open(AM_URL + path, timeout=timeout) as resp:
        return json.load(resp)


def read_secret() -> tuple[dict, str]:
    rc, out, err = kubectl("-n", NAMESPACE, "get", "secret", SECRET, "-o", "json")
    if rc != 0:
        raise RuntimeError(f"kubectl get secret failed: {err.strip()[:300]}")
    secret = json.loads(out)
    raw = base64.b64decode(secret["data"]["alertmanager.yaml"]).decode("utf-8")
    return secret, raw


def write_backup(secret: dict, config: str) -> dict:
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    paths = {
        "secret": BACKUP_DIR / "alertmanager-secret.before.json",
        "config": BACKUP_DIR / "alertmanager-config.before.yaml",
        "sha256": BACKUP_DIR / "alertmanager-config.before.sha256",
    }
    paths["secret"].write_text(json.dumps(secret, indent=2) + "\n", encoding="utf-8")
    paths["config"].write_text(config, encoding="utf-8")
    paths["sha256"].write_text(sha256(config) + "\n", encoding="utf-8")
    return {k: str(v.relative_to(REPO_ROOT)) for k, v in paths.items()}


def build_config(current: str) -> tuple[str, bool, list[str]]:
    """Insert the paging route+receiver into the live config (idempotent)."""
    notes: list[str] = []
    if "receiver: paging" in current and PAGING_MATCHER in current:
        return current, False, ["paging route/receiver already present; no change"]
    if FAULT_ROUTE_BLOCK not in current:
        raise ValueError("fault route block not found in live Alertmanager config; refusing to modify")
    if WEBHOOK_RECEIVER_BLOCK not in current:
        raise ValueError("webhook receiver block not found in live Alertmanager config; refusing to modify")
    if PAGING_MATCHER in current:
        raise ValueError("paging matcher present but receiver paging missing; refusing to modify")
    new = current.replace(FAULT_ROUTE_BLOCK, FAULT_ROUTE_BLOCK + PAGING_ROUTE_BLOCK, 1)
    new = new.replace(WEBHOOK_RECEIVER_BLOCK, WEBHOOK_RECEIVER_BLOCK + PAGING_RECEIVER_BLOCK, 1)
    notes.append("inserted route `Platform.*|Kafka.*|SLO.*` -> paging after the unchanged fault route")
    notes.append("inserted receiver `paging` -> http://host.docker.internal:19095/webhook (send_resolved true)")
    return new, True, notes


def unified_diff(before: str, after: str) -> str:
    return "\n".join(
        difflib.unified_diff(
            before.splitlines(), after.splitlines(), fromfile="live/alertmanager.yaml", tofile="proposed/alertmanager.yaml", lineterm=""
        )
    )


def amtool_check(config_text: str) -> dict:
    rc, out, err = kubectl(
        "-n", NAMESPACE, "exec", "-i", POD, "-c", CONTAINER, "--", "sh", "-c",
        "amtool check-config /dev/stdin", input_text=config_text, timeout=60,
    )
    text = (out + "\n" + err).strip()
    return {"rc": rc, "ok": rc == 0 and "SUCCESS" in text, "output": text[:1200]}


def amtool_routes(config_text: str, names: list[str]) -> dict:
    """Evaluate the route tree for each alert name with amtool in the pod."""
    out: dict[str, str] = {}
    for name in names:
        rc, stdout, stderr = kubectl(
            "-n", NAMESPACE, "exec", "-i", POD, "-c", CONTAINER, "--", "sh", "-c",
            f"amtool config routes test --config.file=/dev/stdin alertname={name}",
            input_text=config_text, timeout=45,
        )
        lines = [ln.strip() for ln in (stdout or "").splitlines() if ln.strip()]
        out[name] = lines[-1] if rc == 0 and lines else f"ERROR(rc={rc}): {(stderr or stdout).strip()[:120]}"
    return out


def check_routes(observed: dict[str, str]) -> dict:
    mismatches = []
    for name, expected in EXPECTED_ROUTES:
        got = observed.get(name)
        if got != expected:
            mismatches.append({"alertname": name, "expected": expected, "got": got})
    return {
        "total": len(EXPECTED_ROUTES),
        "observed": observed,
        "mismatches": mismatches,
        "ok": not mismatches,
    }


def live_route_tests(names: list[str]) -> dict:
    """Route tests against the live mounted config (config_out/alertmanager.env.yaml)."""
    out: dict[str, str] = {}
    for name in names:
        rc, stdout, stderr = kubectl(
            "-n", NAMESPACE, "exec", POD, "-c", CONTAINER, "--", "sh", "-c",
            f"amtool config routes test --config.file=/etc/alertmanager/config_out/alertmanager.env.yaml alertname={name}",
            timeout=45,
        )
        lines = [ln.strip() for ln in (stdout or "").splitlines() if ln.strip()]
        out[name] = lines[-1] if rc == 0 and lines else f"ERROR(rc={rc}): {(stderr or stdout).strip()[:120]}"
    return out


def live_check_config() -> dict:
    rc, out, err = kubectl(
        "-n", NAMESPACE, "exec", POD, "-c", CONTAINER, "--", "sh", "-c",
        "amtool check-config /etc/alertmanager/config_out/alertmanager.env.yaml", timeout=45,
    )
    text = (out + "\n" + err).strip()
    return {"rc": rc, "ok": rc == 0 and "SUCCESS" in text, "output": text[:1200]}


def patch_secret(config_text: str) -> dict:
    b64 = base64.b64encode(config_text.encode("utf-8")).decode("ascii")
    patch = {"data": {"alertmanager.yaml": b64}}
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    patch_path = BACKUP_DIR / "secret-patch.json"
    patch_path.write_text(json.dumps(patch), encoding="utf-8")
    rc, out, err = kubectl(
        "-n", NAMESPACE, "patch", "secret", SECRET, "--type", "merge", "--patch-file", str(patch_path), timeout=60
    )
    return {"rc": rc, "stdout": out.strip()[:200], "stderr": err.strip()[:400], "ok": rc == 0}


def status_summary() -> dict:
    status = am_get("/api/v2/status")
    original = status.get("config", {}).get("original", "")
    return {
        "original_sha256": sha256(original),
        "original": original,
        "paging_route_present": PAGING_MATCHER in original and "receiver: paging" in original,
        "paging_receiver_present": "- name: paging" in original,
        "fault_matcher_intact": FAULT_MATCHER in original,
        "receivers": [r.get("name") for r in status.get("config", {}).get("receivers", [])] if isinstance(status.get("config", {}).get("receivers"), list) else None,
        "am_version": status.get("versionInfo", {}).get("version"),
    }


def wait_reload(timeout: int = 180) -> tuple[dict, float]:
    started = time.time()
    last: dict = {}
    while time.time() - started < timeout:
        try:
            last = status_summary()
        except Exception as exc:  # noqa: BLE001
            last = {"error": str(exc)[:160]}
        if last.get("paging_route_present") and last.get("fault_matcher_intact"):
            return last, round(time.time() - started, 1)
        time.sleep(3)
    last["timeout"] = True
    return last, round(time.time() - started, 1)


def values_file_check() -> dict:
    text = VALUES_FILE.read_text(encoding="utf-8")
    backup = BACKUP_DIR / "kube-prometheus-stack-values.yaml.bak"
    return {
        "path": str(VALUES_FILE.relative_to(REPO_ROOT)),
        "backup": str(backup.relative_to(REPO_ROOT)) if backup.exists() else None,
        "paging_route_present": PAGING_MATCHER in text and "receiver: paging" in text,
        "paging_receiver_present": "name: paging" in text and PAGING_URL in text,
        "fault_matcher_present": FAULT_MATCHER in text,
        "aligned": PAGING_MATCHER in text and "receiver: paging" in text and PAGING_URL in text and FAULT_MATCHER in text,
    }


def restore_backup() -> dict:
    secret_path = BACKUP_DIR / "alertmanager-secret.before.json"
    if not secret_path.exists():
        return {"ok": False, "error": f"backup not found: {secret_path}"}
    secret = json.loads(secret_path.read_text(encoding="utf-8"))
    b64 = secret["data"]["alertmanager.yaml"]
    patch = {"data": {"alertmanager.yaml": b64}}
    patch_path = BACKUP_DIR / "secret-rollback-patch.json"
    patch_path.write_text(json.dumps(patch), encoding="utf-8")
    rc, out, err = kubectl("-n", NAMESPACE, "patch", "secret", SECRET, "--type", "merge", "--patch-file", str(patch_path))
    if rc != 0:
        return {"ok": False, "error": (err or out).strip()[:300]}
    started = time.time()
    restored = False
    last = {}
    while time.time() - started < 180:
        try:
            last = status_summary()
        except Exception:  # noqa: BLE001
            time.sleep(3)
            continue
        if not last.get("paging_route_present") and last.get("fault_matcher_intact"):
            restored = True
            break
        time.sleep(3)
    return {"ok": restored, "seconds": round(time.time() - started, 1), "fault_matcher_intact": last.get("fault_matcher_intact"), "paging_route_present": last.get("paging_route_present")}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Apply/roll back the P1 Alertmanager paging route.")
    parser.add_argument("--dry-run", action="store_true", help="back up and validate the proposed config; do not patch")
    parser.add_argument("--rollback", action="store_true", help="restore the backed-up Alertmanager config")
    parser.add_argument("--out", default=str(DEFAULT_OUT), help="JSON evidence path")
    args = parser.parse_args(argv)

    out_path = Path(args.out)
    if not out_path.is_absolute():
        out_path = REPO_ROOT / out_path
    names = [n for n, _ in EXPECTED_ROUTES]
    problems: list[str] = []
    evidence: dict = {"generated_at": utc_now(), "mode": "rollback" if args.rollback else ("dry-run" if args.dry_run else "apply")}

    if args.rollback:
        ev = restore_backup()
        evidence["rollback"] = ev
        if not ev.get("ok"):
            problems.append(f"rollback failed: {ev}")
        evidence["problems"] = problems
        evidence["ok"] = not problems
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
        print(f"rollback: {json.dumps(ev)}")
        print(f"wrote {out_path}")
        return 0 if not problems else 1

    # ---- before state + backup
    try:
        secret, before = read_secret()
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: could not read Alertmanager secret: {exc}", file=sys.stderr)
        return 2
    backup = write_backup(secret, before)
    try:
        before_status = status_summary()
    except Exception as exc:  # noqa: BLE001
        before_status = {"error": str(exc)[:200]}
    evidence["alertmanager"] = {"namespace": NAMESPACE, "secret": SECRET, "pod": POD, "url": AM_URL}
    evidence["before"] = {
        "config_sha256": sha256(before),
        "backup": backup,
        "fault_matcher_present": FAULT_MATCHER in before,
        "webhook_url_present": "http://host.docker.internal:18000/webhook" in before,
        "paging_present": "receiver: paging" in before,
        "status_original_sha256": before_status.get("original_sha256"),
    }
    print(f"before: config sha256={sha256(before)[:16]} fault_matcher={FAULT_MATCHER in before} backup={backup['config']}")

    # ---- build + validate proposed config (no live change yet)
    try:
        proposed, changed, notes = build_config(before)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    evidence["proposed"] = {
        "changed": changed,
        "notes": notes,
        "config_sha256": sha256(proposed),
        "diff": unified_diff(before, proposed),
        "fault_matcher_present": FAULT_MATCHER in proposed,
        "webhook_url_present": "http://host.docker.internal:18000/webhook" in proposed,
        "paging_url_present": PAGING_URL in proposed,
    }
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    (BACKUP_DIR / "alertmanager-config.proposed.yaml").write_text(proposed, encoding="utf-8")
    (REPO_ROOT / "logs" / "paging" / "route.diff").write_text(evidence["proposed"]["diff"] + "\n", encoding="utf-8")
    print(f"proposed: config sha256={sha256(proposed)[:16]} changed={changed}")
    print("diff:\n" + evidence["proposed"]["diff"])

    proposed_check = amtool_check(proposed)
    proposed_routes = check_routes(amtool_routes(proposed, names))
    evidence["proposed"]["check_config"] = proposed_check
    evidence["proposed"]["route_tests"] = proposed_routes
    print(f"proposed check-config: ok={proposed_check['ok']} | route tests: {proposed_routes['total'] - len(proposed_routes['mismatches'])}/{proposed_routes['total']} ok")
    if not proposed_check["ok"]:
        problems.append("proposed config failed amtool check-config")
    if not proposed_routes["ok"]:
        problems.append(f"proposed config route mismatches: {proposed_routes['mismatches']}")

    if args.dry_run:
        evidence["applied"] = False
        evidence["values_file"] = values_file_check()
        evidence["problems"] = problems
        evidence["ok"] = not problems
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
        print(f"dry-run: not applying. problems={problems if problems else 'none'}")
        print(f"wrote {out_path}")
        return 0 if not problems else 1

    if problems:
        # Do not touch the live secret when the proposed config is invalid.
        evidence["applied"] = False
        evidence["problems"] = problems
        evidence["ok"] = False
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
        print(f"not applying: proposed config failed validation: {problems}", file=sys.stderr)
        return 1

    # ---- apply
    patched = patch_secret(proposed)
    evidence["patch"] = patched
    print(f"patch secret: ok={patched['ok']} {patched['stdout'] or patched['stderr']}")
    if not patched["ok"]:
        problems.append(f"kubectl patch failed: {patched['stderr']}")
        evidence["applied"] = False
        evidence["problems"] = problems
        evidence["ok"] = False
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
        return 1

    # ---- wait for reload + verify live
    after_status, reload_seconds = wait_reload()
    after_secret, after_config = read_secret()
    evidence["post_apply"] = {
        "reload_seconds": reload_seconds,
        "status": {k: v for k, v in after_status.items() if k != "original"},
        "secret_config_sha256": sha256(after_config),
        "secret_matches_proposed": sha256(after_config) == sha256(proposed),
        "paging_url_present": PAGING_URL in after_config,
        "fault_webhook_url_present": "http://host.docker.internal:18000/webhook" in after_config,
    }
    live_check = live_check_config()
    live_routes = check_routes(live_route_tests(names))
    evidence["post_apply"]["live_check_config"] = live_check
    evidence["post_apply"]["live_route_tests"] = live_routes
    evidence["post_apply"]["fault_chain_routes"] = {
        name: live_routes["observed"].get(name) for name, expected in EXPECTED_ROUTES if expected == "webhook"
    }
    evidence["post_apply"]["paging_routes"] = {
        name: live_routes["observed"].get(name) for name, expected in EXPECTED_ROUTES if expected == "paging"
    }
    evidence["values_file"] = values_file_check()
    print(f"post-apply: reload={reload_seconds}s status_ok={after_status.get('paging_route_present') and after_status.get('fault_matcher_intact')} "
          f"live_check={live_check['ok']} live_routes={live_routes['total'] - len(live_routes['mismatches'])}/{live_routes['total']}")

    if not after_status.get("paging_route_present"):
        problems.append("Alertmanager did not reload the paging route within the timeout")
    if not after_status.get("fault_matcher_intact"):
        problems.append("fault matcher missing from live Alertmanager config after apply")
    if sha256(after_config) != sha256(proposed):
        problems.append("secret content differs from the proposed config")
    if not live_check["ok"]:
        problems.append("live amtool check-config failed")
    if not live_routes["ok"]:
        problems.append(f"live route mismatches: {live_routes['mismatches']}")
    if not evidence["values_file"]["aligned"]:
        problems.append("values file does not carry the same paging route/receiver")

    evidence["applied"] = not problems
    if problems:
        # Automatic rollback keeps the fault chain safe if anything is off.
        print(f"post-apply checks failed, rolling back: {problems}", file=sys.stderr)
        rb = restore_backup()
        evidence["rollback"] = rb
        evidence["problems"] = problems
        evidence["ok"] = False
    else:
        evidence["problems"] = []
        evidence["ok"] = True

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
    print(f"result: applied={evidence['applied']} ok={evidence['ok']} problems={evidence['problems'] if evidence['problems'] else 'none'}")
    print(f"wrote {out_path}")
    return 0 if evidence["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
