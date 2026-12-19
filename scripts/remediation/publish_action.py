#!/usr/bin/env python
"""Publish a contract-valid structured action to the isolated `actions_real` topic.

This script exists for the P0-A real-Kubernetes closed-loop proof. It builds an
action message that satisfies schemas/action.json (including the optional
structured remediation fields operation/namespace/deployment/params) and
produces it with a real Kafka producer (aiokafka from the project venv).

IMPORTANT: unless --from-file is used, these actions are SCRIPT-PRODUCED, not
LLM-emitted. The agent metadata says so explicitly
(model="script-producer (not LLM-emitted)"). The real agent-emitted pending-cpu
action is produced separately by the Python consumer; this script can republish
such a captured message with --from-file.

Scenarios:
    pending-cpu      patch_resources faults/pending-cpu container=app cpu_request=2 cpu_limit=2
    patch-memory     patch_resources faults/pending-cpu container=app memory_request=64Mi memory_limit=128Mi
    scale            scale_deployment faults/scale-test replicas=2
    scale-zero       scale_deployment faults/scale-test replicas=0
    rollback         rollback_deployment faults/rollback-test (previous revision)
    rollback-rev1    rollback_deployment faults/rollback-test to_revision=1
    deny-replicas    scale_deployment faults/pending-cpu replicas=5        (OPA deny: > 3)
    deny-namespace   scale_deployment kube-system/coredns replicas=1       (OPA deny: namespace)
    deny-cpu         patch_resources faults/pending-cpu cpu_request=50     (OPA deny: > 8 cores)
    deny-missing     scale_deployment faults/pending-cpu (no params)       (OPA deny: params.replicas)
    deny-text-only   text-only suggestion (no operation)                   (OPA deny: no operation)
    auth             patch_resources faults/pending-cpu cpu_request=2      (pending action for auth test)

Usage:
    .venv\\Scripts\\python.exe scripts/remediation/publish_action.py \\
        --scenario pending-cpu --topic actions_real \\
        --out-dir logs/remediation/actions
    .venv\\Scripts\\python.exe scripts/remediation/publish_action.py \\
        --from-file logs/remediation/actions/agent-pending-cpu.json --topic actions_real
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT / "python" / "src") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "python" / "src"))

MODEL = "script-producer (not LLM-emitted)"
PROMPT_VERSION = "remediation-script-2026-12-19.1"


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


SCENARIOS: dict[str, dict[str, Any]] = {
    "pending-cpu": {
        "incident_type": "pod_pending",
        "root_cause": "Deployment faults/pending-cpu requests 100 CPU, far above any node's allocatable CPU, so its pod cannot be scheduled (Unschedulable: Insufficient cpu).",
        "confidence": 0.97,
        "actions": [
            {
                "action": "Patch the app container CPU request and limit of deployment pending-cpu to 2 cores so the pod becomes schedulable",
                "target": "deployment/faults/pending-cpu",
                "reason": "The 100-core request/limit exceeds node allocatable CPU; patching request and limit to 2 makes the pod schedulable while keeping the workload bounded.",
                "operation": "patch_resources",
                "namespace": "faults",
                "deployment": "pending-cpu",
                "params": {"container": "app", "cpu_request": "2", "cpu_limit": "2"},
            }
        ],
        "evidence": [
            {"source": "kubectl get deployment pending-cpu -n faults -o jsonpath='{.spec.template.spec.containers[0].resources}'", "detail": "requests.cpu=100, limits.cpu=100, memory=32Mi"},
            {"source": "kubectl describe pod -n faults -l app=pending-cpu", "detail": "0/2 nodes are available: insufficient cpu; pod phase Pending"},
        ],
    },
    "patch-memory": {
        "incident_type": "oom_killed",
        "root_cause": "The pending-cpu container is limited to 32Mi memory, which is too small for the workload and causes OOMKilled restarts.",
        "confidence": 0.9,
        "actions": [
            {
                "action": "Raise the memory request/limit of deployment pending-cpu from 32Mi to 64Mi/128Mi",
                "target": "deployment/faults/pending-cpu",
                "reason": "The observed OOMKilled restarts are caused by the 32Mi limit; 128Mi gives headroom without exceeding the policy cap.",
                "operation": "patch_resources",
                "namespace": "faults",
                "deployment": "pending-cpu",
                "params": {"container": "app", "memory_request": "64Mi", "memory_limit": "128Mi"},
            }
        ],
        "evidence": [
            {"source": "kubectl get deployment pending-cpu -n faults -o jsonpath='{.spec.template.spec.containers[0].resources}'", "detail": "memory request/limit=32Mi"},
            {"source": "kubectl get pod -n faults -l app=pending-cpu", "detail": "container app terminated with reason OOMKilled (exit 137)"},
        ],
    },
    "scale": {
        "incident_type": "high_latency",
        "root_cause": "Deployment faults/scale-test is running a single replica while request latency is elevated; a second replica provides headroom.",
        "confidence": 0.86,
        "actions": [
            {
                "action": "Scale deployment scale-test in faults from 1 to 2 replicas",
                "target": "deployment/faults/scale-test",
                "reason": "Two replicas absorb the current request rate; the policy allows up to 3.",
                "operation": "scale_deployment",
                "namespace": "faults",
                "deployment": "scale-test",
                "params": {"replicas": 2},
            }
        ],
        "evidence": [
            {"source": "kubectl get deployment scale-test -n faults", "detail": "READY 1/1, spec.replicas=1"},
            {"source": "scripts/remediation/run_real_demo.ps1", "detail": "test Deployment created in faults for the scale drill"},
        ],
    },
    "scale-zero": {
        "incident_type": "capacity_cleanup",
        "root_cause": "Deployment faults/scale-test is idle after the drill; scaling it to zero releases capacity.",
        "confidence": 0.8,
        "actions": [
            {
                "action": "Scale deployment scale-test in faults to 0 replicas",
                "target": "deployment/faults/scale-test",
                "reason": "Test workload is no longer needed. (Demonstrates the replicas=0 boundary of the policy; the demo may instead delete the test Deployment.)",
                "operation": "scale_deployment",
                "namespace": "faults",
                "deployment": "scale-test",
                "params": {"replicas": 0},
            }
        ],
        "evidence": [{"source": "scripts/remediation/run_real_demo.ps1", "detail": "scale-test is a drill-only Deployment in faults"}],
    },
    "rollback": {
        "incident_type": "bad_rollout",
        "root_cause": "Deployment faults/rollback-test was updated to an image tag that does not exist; new pods stay in ImagePullBackOff while the previous revision was healthy.",
        "confidence": 0.95,
        "actions": [
            {
                "action": "Roll back deployment rollback-test in faults to its previous ReplicaSet revision",
                "target": "deployment/faults/rollback-test",
                "reason": "Revision 2 points at nginx:1.27.99-nonexistent; restoring the revision-1 pod template returns the Deployment to a healthy image.",
                "operation": "rollback_deployment",
                "namespace": "faults",
                "deployment": "rollback-test",
                "params": {},
            }
        ],
        "evidence": [
            {"source": "kubectl rollout history deployment/rollback-test -n faults", "detail": "revision 1: nginx:1.27-alpine (healthy); revision 2: nginx:1.27.99-nonexistent"},
            {"source": "kubectl get pods -n faults -l app=rollback-test", "detail": "revision-2 pods ImagePullBackOff"},
        ],
    },
    "rollback-rev1": {
        "incident_type": "bad_rollout",
        "root_cause": "Deployment faults/rollback-test revision 2 is unhealthy; revision 1 was the last good template.",
        "confidence": 0.95,
        "actions": [
            {
                "action": "Roll back deployment rollback-test in faults explicitly to revision 1",
                "target": "deployment/faults/rollback-test",
                "reason": "Explicit to_revision=1 restores the known-good template.",
                "operation": "rollback_deployment",
                "namespace": "faults",
                "deployment": "rollback-test",
                "params": {"to_revision": 1},
            }
        ],
        "evidence": [
            {"source": "kubectl rollout history deployment/rollback-test -n faults", "detail": "revision 1 is the last good template"},
        ],
    },
    "deny-replicas": {
        "incident_type": "high_latency",
        "root_cause": "A large scale-up was proposed to absorb load, far above the remediation policy's replica cap.",
        "confidence": 0.7,
        "actions": [
            {
                "action": "Scale deployment pending-cpu in faults to 5 replicas",
                "target": "deployment/faults/pending-cpu",
                "reason": "Deliberate policy-deny probe: replicas 5 exceeds the allowed maximum of 3.",
                "operation": "scale_deployment",
                "namespace": "faults",
                "deployment": "pending-cpu",
                "params": {"replicas": 5},
            }
        ],
        "evidence": [{"source": "scripts/remediation/publish_action.py", "detail": "OPA deny probe: replicas=5 (>3)"}],
    },
    "deny-namespace": {
        "incident_type": "control_plane_health",
        "root_cause": "A remediation proposal targets a cluster-critical namespace; the policy only permits the faults namespace.",
        "confidence": 0.6,
        "actions": [
            {
                "action": "Scale deployment coredns in kube-system to 1 replica",
                "target": "deployment/kube-system/coredns",
                "reason": "Deliberate policy-deny probe: kube-system is outside the allowed namespaces.",
                "operation": "scale_deployment",
                "namespace": "kube-system",
                "deployment": "coredns",
                "params": {"replicas": 1},
            }
        ],
        "evidence": [{"source": "scripts/remediation/publish_action.py", "detail": "OPA deny probe: namespace=kube-system"}],
    },
    "deny-cpu": {
        "incident_type": "resource_hotspot",
        "root_cause": "A proposed resource patch asks for 50 CPU cores, far above the policy cap and node capacity.",
        "confidence": 0.6,
        "actions": [
            {
                "action": "Patch the app container CPU request of deployment pending-cpu to 50 cores",
                "target": "deployment/faults/pending-cpu",
                "reason": "Deliberate policy-deny probe: cpu_request 50 exceeds the allowed maximum of 8 cores.",
                "operation": "patch_resources",
                "namespace": "faults",
                "deployment": "pending-cpu",
                "params": {"container": "app", "cpu_request": "50"},
            }
        ],
        "evidence": [{"source": "scripts/remediation/publish_action.py", "detail": "OPA deny probe: cpu_request=50 (>8)"}],
    },
    "deny-missing": {
        "incident_type": "high_latency",
        "root_cause": "A scale proposal is missing its replicas parameter.",
        "confidence": 0.5,
        "actions": [
            {
                "action": "Scale deployment pending-cpu in faults without specifying replicas",
                "target": "deployment/faults/pending-cpu",
                "reason": "Deliberate policy-deny probe: params.replicas is missing.",
                "operation": "scale_deployment",
                "namespace": "faults",
                "deployment": "pending-cpu",
                "params": {},
            }
        ],
        "evidence": [{"source": "scripts/remediation/publish_action.py", "detail": "OPA deny probe: missing params.replicas"}],
    },
    "deny-text-only": {
        "incident_type": "pvc_pending",
        "root_cause": "The PVC is pending; the proposed fix is an advisory text-only suggestion (no structured operation).",
        "confidence": 0.75,
        "actions": [
            {
                "action": "Check the PVC storage class and create a matching PV",
                "target": "pvc/faults/data-pvc",
                "reason": "Deliberate policy-deny probe: text-only suggestion has no executable operation for the Kubernetes backend.",
            }
        ],
        "evidence": [{"source": "scripts/remediation/publish_action.py", "detail": "OPA deny probe: operation empty (text-only)"}],
    },
    "auth": {
        "incident_type": "pod_pending",
        "root_cause": "Deployment faults/auth-test runs with a 10m CPU request; a small CPU bump is proposed for the approval-API auth / UI / notify test.",
        "confidence": 0.9,
        "actions": [
            {
                "action": "Patch the app container CPU request/limit of deployment auth-test to 20m/50m",
                "target": "deployment/faults/auth-test",
                "reason": "Auth/UI test: this action stays pending until an authorized approve call is made, so unauthorized/authorized requests can be tested without touching pending-cpu.",
                "operation": "patch_resources",
                "namespace": "faults",
                "deployment": "auth-test",
                "params": {"container": "app", "cpu_request": "20m", "cpu_limit": "50m"},
            }
        ],
        "evidence": [{"source": "scripts/remediation/publish_action.py", "detail": "pending action for EXECUTOR_API_TOKEN auth + UI + notify test"}],
    },
    "verify-fail": {
        "incident_type": "bad_rollout",
        "root_cause": "Deployment faults/verify-fail-test revision 2 is healthy, but revision 1 requested 100 CPU and was never schedulable; rolling back to revision 1 restores an unschedulable template.",
        "confidence": 0.9,
        "actions": [
            {
                "action": "Roll back deployment verify-fail-test in faults explicitly to revision 1 (a deliberately unschedulable template)",
                "target": "deployment/faults/verify-fail-test",
                "reason": "Deliberate verification-failure probe: the rollback write succeeds but the pod cannot become Ready, so verification must fail the action with rollback_needed=true (never silently executed).",
                "operation": "rollback_deployment",
                "namespace": "faults",
                "deployment": "verify-fail-test",
                "params": {"to_revision": 1},
            }
        ],
        "evidence": [
            {"source": "kubectl rollout history deployment/verify-fail-test -n faults", "detail": "revision 1: 100 CPU request (Pending); revision 2: 10m request (Running)"},
            {"source": "scripts/remediation/publish_action.py", "detail": "verification-failure probe (expects state=failed, verification.verified=false, rollback_needed=true)"},
        ],
    },
}


def build_action(scenario: str, action_id: str | None, incident_id: str | None) -> dict[str, Any]:
    spec = SCENARIOS[scenario]
    now = utc_now()
    action_id = action_id or str(uuid.uuid4())
    incident_id = incident_id or str(uuid.uuid4())
    actions = []
    for a in spec["actions"]:
        item: dict[str, Any] = {
            "action": a["action"],
            "target": a.get("target", ""),
            "reason": a.get("reason", ""),
            "requires_approval": True,
        }
        if a.get("operation"):
            item["operation"] = a["operation"]
            item["namespace"] = a.get("namespace", "")
            item["deployment"] = a.get("deployment", "")
            item["params"] = a.get("params", {})
        actions.append(item)
    return {
        "schema_version": "1.0",
        "action_id": action_id,
        "incident_id": incident_id,
        "incident_type": spec.get("incident_type", ""),
        "fingerprint": f"remediation:{scenario}:{incident_id}",
        "status": "proposed",
        "requires_approval": True,
        "diagnosis": {
            "status": "diagnosed",
            "root_cause": spec["root_cause"],
            "confidence": spec["confidence"],
            "evidence": spec["evidence"],
            "actions": actions,
            "requires_approval": True,
            "summary": f"SCRIPT-PRODUCED action for the P0-A real remediation proof (scenario={scenario}); not LLM-emitted.",
        },
        "agent": {
            "model": MODEL,
            "prompt_version": PROMPT_VERSION,
            "steps": 0,
            "tool_calls": 0,
            "tools": [],
        },
        "created_at": now,
    }


async def produce(bootstrap: str, topic: str, key: str, payload: bytes) -> None:
    from aiokafka import AIOKafkaProducer

    producer = AIOKafkaProducer(bootstrap_servers=bootstrap)
    await producer.start()
    try:
        meta = await producer.send_and_wait(topic, value=payload, key=key.encode("utf-8"))
        print(
            json.dumps(
                {
                    "produced": True,
                    "topic": meta.topic,
                    "partition": meta.partition,
                    "offset": meta.offset,
                    "key": key,
                }
            )
        )
    finally:
        await producer.stop()


def main() -> int:
    parser = argparse.ArgumentParser(description="Publish a structured remediation action to Kafka")
    parser.add_argument("--scenario", choices=sorted(SCENARIOS), help="script-produced scenario to build")
    parser.add_argument("--from-file", help="republish an existing action JSON message (e.g. a real agent-emitted action)")
    parser.add_argument("--action-id", default="", help="override action_id (must be unique per topic)")
    parser.add_argument("--incident-id", default="", help="override incident_id")
    parser.add_argument("--bootstrap", default="localhost:29092")
    parser.add_argument("--topic", default="actions_real")
    parser.add_argument("--out-dir", default="logs/remediation/actions")
    parser.add_argument("--dry-run", action="store_true", help="write the JSON file but do not produce")
    args = parser.parse_args()

    if not args.scenario and not args.from_file:
        parser.error("provide --scenario or --from-file")
    if args.scenario and args.from_file:
        parser.error("--scenario and --from-file are mutually exclusive")

    if args.from_file:
        raw_text = Path(args.from_file).read_text(encoding="utf-8")
        action = json.loads(raw_text)
        # re-validate against the current schema/contract before producing
        try:
            from edap.schemas import Action  # type: ignore

            Action.model_validate(action)
        except Exception as exc:  # noqa: BLE001
            print(f"WARNING: local schema validation unavailable/failed: {exc}", file=sys.stderr)
        scenario = "from-file"
    else:
        action = build_action(args.scenario, args.action_id or None, args.incident_id or None)
        scenario = args.scenario

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    out_file = out_dir / f"{scenario}-{action['action_id']}.json"
    encoded = json.dumps(action, indent=2, ensure_ascii=False)
    out_file.write_text(encoded + "\n", encoding="utf-8")

    summary = {
        "scenario": scenario,
        "action_id": action["action_id"],
        "incident_id": action["incident_id"],
        "topic": args.topic,
        "file": str(out_file),
        "llm_emitted": "script-producer" not in str(action.get("agent", {}).get("model", "")),
        "dry_run": args.dry_run,
        "produced": False,
    }
    if not args.dry_run:
        asyncio.run(produce(args.bootstrap, args.topic, action["incident_id"], (encoded + "\n").encode("utf-8")))
        summary["produced"] = True
    print(json.dumps(summary))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
