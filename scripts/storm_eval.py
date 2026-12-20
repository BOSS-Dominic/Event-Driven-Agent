#!/usr/bin/env python3
"""Alert-storm correlation evaluation: N alerts -> 1 correlated incident.

Scenario (clearly labelled): **synthetic-but-real-gateway storm over a real
fault**. A real crashloop fault (``faults/03-crashloop-bad-command.yaml``) fires
the real ``KubePodCrashLoopFault`` alert. That real alert payload plus five
synthetic Alertmanager-v4 webhooks (same workload / two control workloads) are
POSTed to a dedicated real gateway instance (``bin/gateway.exe``) and consumed
by a dedicated real aggregator instance (``bin/aggregator.exe``) on dedicated
topics. The real fault is active during the agent diagnosis, so the agent gets
live Kubernetes/Prometheus evidence; the storm alert mix itself is synthetic
(only one alert name is really firing).

Chain:
    alerts -> storm gateway -> storm_raw -> storm aggregator -> storm_incidents
           -> python -m edap.correlator (window 120s) -> storm_correlated
           -> python -m edap.consumer (CORRELATE=true) -> storm_actions -> diagnose

Evidence written to ``eval/results/storm-<stamp>.json`` and ``.md``:
  * 6 alerts (1 real + 5 synthetic), 6 ungrouped incidents vs 3 correlated;
    the storm workload's 3 alerts become 1 correlated incident;
  * grouping pairwise precision/recall/F1 + group-level exact match;
  * the agent diagnosis for the correlated storm incident via the real Kafka
    consumer (CORRELATE=true), including root cause, tools, structured action;
  * raw events, incidents, correlated incidents and action messages.

Run:
    .venv\\Scripts\\python scripts\\storm_eval.py
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from datetime import timedelta
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import yaml  # noqa: E402
from aiokafka import AIOKafkaConsumer, TopicPartition  # noqa: E402

from edap.agent import PROMPT_VERSION  # noqa: E402
from edap.case_memory import utc_now  # noqa: E402
from edap.correlator import infer_workload  # noqa: E402
from edap.env import load_env  # noqa: E402
from eval import common as c  # noqa: E402
from eval.capture import EXPECTED_LABEL_PREFIXES  # noqa: E402
from eval.score import match_groups  # noqa: E402

SCENARIO_ID = "crashloop-01"
WINDOW_SECONDS = 120
CORRELATOR_MAX_SECONDS = 135
STORM_WORKLOAD_KEY = "faults/deployment/crashloop-bad-command"
CONTROL_B_KEY = "faults/deployment/other-app"
CONTROL_C_KEY = "unknown/alert/KubeKafkaConsumerLagFault"
STORM_GROUP_KEY = "storm-A"
CONTROL_B_GROUP = "control-B"
CONTROL_C_GROUP = "control-C"

GATEWAY_HTTP_PORT = 18001
GATEWAY_METRICS_PORT = 19101
AGGREGATOR_METRICS_PORT = 19102

_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


# ---------------------------------------------------------------------------
# small helpers
# ---------------------------------------------------------------------------
def http_json(url: str, *, method: str = "GET", payload: Any | None = None, timeout: float = 10.0) -> Any:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    with _OPENER.open(request, timeout=timeout) as response:
        body = response.read()
    return json.loads(body) if body else None


def wait_http(url: str, *, timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    last = ""
    while time.monotonic() < deadline:
        try:
            with _OPENER.open(url, timeout=1.5) as response:
                if response.status == 200:
                    return
        except Exception as exc:  # noqa: BLE001 - poll until ready
            last = f"{type(exc).__name__}: {exc}"
        time.sleep(0.5)
    raise TimeoutError(f"{url} not ready within {timeout:.0f}s ({last})")


def start_proc(cmd: list[str], env: dict[str, str], log_path: Path) -> tuple[subprocess.Popen[bytes], Any]:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    handle = open(log_path, "w", encoding="utf-8")
    proc = subprocess.Popen(cmd, cwd=str(ROOT), env=env, stdout=handle, stderr=subprocess.STDOUT)
    return proc, handle


def stop_proc(proc: subprocess.Popen[bytes] | None, handle: Any | None = None) -> None:
    if proc is not None and proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
    if handle is not None:
        try:
            handle.close()
        except Exception:  # noqa: BLE001
            pass


def webhook_payload(
    labels: dict[str, str],
    annotations: dict[str, str],
    starts_at: str,
    *,
    alertname: str,
) -> dict[str, Any]:
    return {
        "version": "4",
        "groupKey": f'{{}}:{{alertname="{alertname}"}}',
        "truncatedAlerts": 0,
        "status": "firing",
        "receiver": "webhook",
        "groupLabels": {},
        "commonLabels": labels,
        "commonAnnotations": annotations,
        "externalURL": "",
        "alerts": [
            {
                "status": "firing",
                "labels": labels,
                "annotations": annotations,
                "startsAt": starts_at,
                "endsAt": "0001-01-01T00:00:00Z",
                "generatorURL": "",
                "fingerprint": "",
            }
        ],
    }


async def consume_topic(
    topic: str,
    expected: int,
    *,
    timeout: float,
    group_prefix: str,
    stop_when: Any = None,
) -> list[dict[str, Any]]:
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=[c.KAFKA_BOOTSTRAP],
        group_id=f"{group_prefix}-{uuid.uuid4().hex[:6]}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    await consumer.start()
    found: list[dict[str, Any]] = []
    deadline = time.monotonic() + timeout
    last_new = time.monotonic()
    try:
        while time.monotonic() < deadline and len(found) < expected:
            try:
                record = await asyncio.wait_for(consumer.getone(), timeout=0.8)
            except asyncio.TimeoutError:
                if stop_when is not None and stop_when() and time.monotonic() - last_new > 3.0:
                    break
                continue
            try:
                value = json.loads(record.value)
            except (TypeError, ValueError):
                continue
            if isinstance(value, dict):
                found.append(value)
                last_new = time.monotonic()
        # Short grace period to catch any extra outputs.
        grace = time.monotonic() + 2.0
        while time.monotonic() < grace:
            try:
                record = await asyncio.wait_for(consumer.getone(), timeout=0.4)
            except asyncio.TimeoutError:
                break
            try:
                value = json.loads(record.value)
            except (TypeError, ValueError):
                continue
            if isinstance(value, dict):
                found.append(value)
    finally:
        await consumer.stop()
    return found


# ---------------------------------------------------------------------------
# alert mix
# ---------------------------------------------------------------------------
def build_alerts(real_alert: dict[str, Any]) -> list[dict[str, Any]]:
    """Build the 3-alert storm for the real workload + 2 control groups."""
    labels_real = {str(k): str(v) for k, v in (real_alert.get("labels") or {}).items()}
    annotations_real = {
        str(k): str(v) for k, v in (real_alert.get("annotations") or {}).items()
    }
    pod = labels_real.get("pod", "crashloop-bad-command-866ff84ffb-xxxxx")
    namespace = labels_real.get("namespace", "faults")
    alertname_real = labels_real.get("alertname", "KubePodCrashLoopFault")
    active_at = str(real_alert.get("activeAt") or c.iso(c.now_utc() - timedelta(seconds=5)))
    base = c.now_utc() - timedelta(seconds=3)

    alerts: list[dict[str, Any]] = []

    def add(
        alert_id: str,
        expected_group: str,
        provenance: str,
        alertname: str,
        labels: dict[str, str],
        annotations: dict[str, str],
        starts_at: str,
    ) -> None:
        alerts.append(
            {
                "alert_id": alert_id,
                "expected_group": expected_group,
                "provenance": provenance,
                "alertname": alertname,
                "labels": labels,
                "annotations": annotations,
                "starts_at": starts_at,
            }
        )

    # --- storm workload A: 1 real alert + 2 synthetic alerts for the same pod ---
    add(
        "A-real",
        STORM_GROUP_KEY,
        "real (Prometheus KubePodCrashLoopFault -> Alertmanager; payload copied to the storm gateway)",
        alertname_real,
        dict(labels_real),
        dict(annotations_real),
        active_at,
    )
    labels_pending = dict(labels_real)
    labels_pending["alertname"] = "KubePodPendingFault"
    add(
        "A-synth-pending",
        STORM_GROUP_KEY,
        "synthetic (same pod/workload labels, alertname KubePodPendingFault)",
        "KubePodPendingFault",
        labels_pending,
        {
            "summary": f"Pod {pod} is Pending",
            "description": f"namespace={namespace} pod={pod}",
        },
        c.iso(base + timedelta(seconds=1)),
    )
    labels_oom = dict(labels_real)
    labels_oom["alertname"] = "KubePodOOMKilledFault"
    add(
        "A-synth-oom",
        STORM_GROUP_KEY,
        "synthetic (same pod/workload labels, alertname KubePodOOMKilledFault)",
        "KubePodOOMKilledFault",
        labels_oom,
        {
            "summary": f"Pod {pod} was OOMKilled",
            "description": f"namespace={namespace} pod={pod}",
        },
        c.iso(base + timedelta(seconds=2)),
    )

    # --- control B: a different workload (must NOT be merged with A) ---
    other_pod = "other-app-7f9c8d6b5-abcde"
    for index, alertname in enumerate(("KubePodPendingFault", "KubePodCrashLoopFault")):
        labels_b = {
            "alertname": alertname,
            "namespace": namespace,
            "pod": other_pod,
            "container": "app",
            "severity": "warning",
        }
        add(
            f"B-synth-{index + 1}",
            CONTROL_B_GROUP,
            f"synthetic control workload ({alertname}, pod {other_pod})",
            alertname,
            labels_b,
            {
                "summary": f"{alertname} for {other_pod}",
                "description": f"namespace={namespace} pod={other_pod}",
            },
            c.iso(base + timedelta(seconds=3 + index)),
        )

    # --- control C: alert without workload labels (fallback key namespace+alertname) ---
    labels_c = {"alertname": "KubeKafkaConsumerLagFault", "severity": "warning"}
    add(
        "C-synth-lag",
        CONTROL_C_GROUP,
        "synthetic control (no workload labels; fallback namespace+alertname)",
        "KubeKafkaConsumerLagFault",
        labels_c,
        {
            "summary": "Aggregator consumer lag is high",
            "description": "group=aggregator topic=raw_events total lag=1234",
        },
        c.iso(base + timedelta(seconds=5)),
    )
    return alerts


def expected_groups(alerts: list[dict[str, Any]]) -> dict[str, set[str]]:
    groups: dict[str, set[str]] = {}
    for alert in alerts:
        groups.setdefault(str(alert["expected_group"]), set()).add(str(alert["alert_id"]))
    return groups


def grouping_metrics(
    alerts: list[dict[str, Any]],
    correlated: list[dict[str, Any]],
    alert_by_event_id: dict[str, str],
) -> dict[str, Any]:
    expected = expected_groups(alerts)
    predicted: dict[str, set[str]] = {}
    for item in correlated:
        key = str((item.get("correlation") or {}).get("group_key") or item.get("fingerprint") or "")
        members = set()
        for member in (item.get("correlation") or {}).get("members") or []:
            event_id = str(member.get("event_id") or "")
            alert_id = alert_by_event_id.get(event_id)
            if alert_id:
                members.add(alert_id)
        predicted[key] = members

    def pairs(groups: dict[str, set[str]]) -> set[frozenset[str]]:
        result: set[frozenset[str]] = set()
        for members in groups.values():
            ordered = sorted(members)
            for i, left in enumerate(ordered):
                for right in ordered[i + 1 :]:
                    result.add(frozenset((left, right)))
        return result

    true_pairs = pairs(expected)
    pred_pairs = pairs(predicted)
    tp = len(true_pairs & pred_pairs)
    precision = tp / len(pred_pairs) if pred_pairs else None
    recall = tp / len(true_pairs) if true_pairs else None
    f1 = (
        2 * precision * recall / (precision + recall)
        if precision is not None and recall is not None and (precision + recall) > 0
        else None
    )
    exact = {frozenset(group) for group in expected.values()} == {
        frozenset(group) for group in predicted.values()
    }
    # Map workload keys back to the labelled groups for a readable report.
    key_to_group = {}
    for item in correlated:
        key = str((item.get("correlation") or {}).get("group_key") or "")
        group = str((item.get("correlation") or {}).get("workload", {}).get("group"))
        key_to_group[key] = group
    labelled_predicted = {group: sorted(members) for group, members in predicted.items()}
    return {
        "pairwise": {
            "true_pairs": len(true_pairs),
            "predicted_pairs": len(pred_pairs),
            "true_positive_pairs": tp,
            "false_positive_pairs": len(pred_pairs - true_pairs),
            "false_negative_pairs": len(true_pairs - pred_pairs),
            "precision": round(precision, 4) if precision is not None else None,
            "recall": round(recall, 4) if recall is not None else None,
            "f1": round(f1, 4) if f1 is not None else None,
        },
        "group_level_exact": exact,
        "expected_groups": {group: sorted(members) for group, members in expected.items()},
        "predicted_groups_by_key": labelled_predicted,
        "correlated_count": len(correlated),
        "alert_count": len(alerts),
        "storm_A": {
            "alerts": len(expected[STORM_GROUP_KEY]),
            "ungrouped_incidents": len(expected[STORM_GROUP_KEY]),
            "correlated_incidents": sum(
                1 for members in predicted.values() if members and members <= expected[STORM_GROUP_KEY]
            ),
            "reduction_percent": round(
                (1 - sum(1 for members in predicted.values() if members and members <= expected[STORM_GROUP_KEY]) / len(expected[STORM_GROUP_KEY])) * 100,
                1,
            ),
        },
        "overall": {
            "alerts": len(alerts),
            "ungrouped_incidents": len(alerts),
            "correlated_incidents": len(correlated),
            "reduction_percent": round((1 - len(correlated) / len(alerts)) * 100, 1),
        },
    }


# ---------------------------------------------------------------------------
# agent scoring (consumer path)
# ---------------------------------------------------------------------------
def score_action(
    action: dict[str, Any],
    scenario: dict[str, Any],
    rubric: dict[str, Any],
) -> dict[str, Any]:
    diag = action.get("diagnosis") or {}
    status = diag.get("status")
    root_text = " ".join(
        str(diag.get(key, "")) for key in ("root_cause", "suggestion", "summary")
    )
    groups = (rubric.get("scenarios", {}).get(SCENARIO_ID) or {}).get("root_cause_groups", [])
    root_correct = bool(groups) and status == "diagnosed" and match_groups(root_text, groups)
    evidence = diag.get("evidence") or []
    evidence_text = " ".join(
        [str(item.get("source", "")) + " " + str(item.get("detail", "")) for item in evidence]
        + [root_text]
    ).lower()
    required = scenario.get("required_evidence_keywords", [])
    evidence_hits = [kw for kw in required if kw.lower() in evidence_text]
    expected_runbook = str(scenario.get("expected_runbook", ""))
    citation_hit = bool(expected_runbook) and any(
        expected_runbook.lower()
        in (str(item.get("source", "")) + " " + str(item.get("detail", ""))).lower()
        for item in evidence
    )
    agent_meta = action.get("agent") or {}
    tools = [str(tool) for tool in agent_meta.get("tools") or []]
    expected_tools = scenario.get("expected_tools_core", [])
    tool_hits = [tool for tool in expected_tools if tool in tools]
    structured = [
        {
            "operation": act.get("operation", ""),
            "namespace": act.get("namespace", ""),
            "deployment": act.get("deployment", ""),
            "params": act.get("params", {}),
        }
        for act in (diag.get("actions") or [])
        if isinstance(act, dict) and act.get("operation")
    ]
    return {
        "action_id": action.get("action_id", ""),
        "incident_id": action.get("incident_id", ""),
        "incident_type": action.get("incident_type", ""),
        "prompt_version": agent_meta.get("prompt_version", ""),
        "status": status,
        "root_cause_correct": root_correct,
        "root_cause": diag.get("root_cause", ""),
        "summary": diag.get("summary", ""),
        "evidence_all": bool(required) and len(evidence_hits) == len(required),
        "evidence_hit_rate": round(len(evidence_hits) / len(required), 4) if required else 0.0,
        "citation_hit": citation_hit,
        "tools": tools,
        "tool_recall": round(len(tool_hits) / len(expected_tools), 4) if expected_tools else 0.0,
        "steps": agent_meta.get("steps", 0),
        "tool_calls": agent_meta.get("tool_calls", 0),
        "structured_actions": structured,
        "actions_count": len(diag.get("actions") or []),
        "requires_approval": action.get("requires_approval"),
        "correlation_meta": agent_meta.get("correlation"),
        "evidence_count": len(evidence),
        "evidence_sources": [str(item.get("source", "")) for item in evidence],
        "diagnosis": diag,
    }


# ---------------------------------------------------------------------------
# cleanup helpers
# ---------------------------------------------------------------------------
def create_topics(specs: list[tuple[str, int]]) -> list[dict[str, Any]]:
    """Create the dedicated storm topics before any producer writes to them.

    Kafka auto-topic creation is disabled on the Compose broker; without this
    the dedicated gateway returns 503 "failed to publish event" on the first
    alert. Mirrors the topic bootstrap used by `kafka-init`/`eval.capture`.
    """
    results = []
    for topic, partitions in specs:
        try:
            proc = subprocess.run(
                [
                    "docker",
                    "exec",
                    "edap-kafka",
                    "/opt/kafka/bin/kafka-topics.sh",
                    "--bootstrap-server",
                    "localhost:9092",
                    "--create",
                    "--if-not-exists",
                    "--topic",
                    topic,
                    "--partitions",
                    str(partitions),
                    "--replication-factor",
                    "1",
                ],
                capture_output=True,
                text=True,
                timeout=30,
            )
            results.append(
                {
                    "topic": topic,
                    "partitions": partitions,
                    "returncode": proc.returncode,
                    "stderr": proc.stderr.strip()[-200:],
                }
            )
        except Exception as exc:  # noqa: BLE001
            results.append({"topic": topic, "error": f"{type(exc).__name__}: {exc}"})
    return results


def delete_topics(topics: list[str]) -> list[dict[str, Any]]:
    results = []
    for topic in topics:
        try:
            proc = subprocess.run(
                [
                    "docker",
                    "exec",
                    "edap-kafka",
                    "/opt/kafka/bin/kafka-topics.sh",
                    "--bootstrap-server",
                    "localhost:9092",
                    "--delete",
                    "--topic",
                    topic,
                ],
                capture_output=True,
                text=True,
                timeout=30,
            )
            results.append({"topic": topic, "returncode": proc.returncode, "stderr": proc.stderr.strip()[-200:]})
        except Exception as exc:  # noqa: BLE001
            results.append({"topic": topic, "error": f"{type(exc).__name__}: {exc}"})
    return results


def delete_redis_prefix(prefix: str) -> list[str]:
    deleted: list[str] = []
    try:
        scan = subprocess.run(
            ["docker", "exec", "edap-redis", "redis-cli", "--scan", "--pattern", f"{prefix}*"],
            capture_output=True,
            text=True,
            timeout=30,
        )
        keys = [line.strip() for line in scan.stdout.splitlines() if line.strip()]
        for key in keys:
            subprocess.run(
                ["docker", "exec", "edap-redis", "redis-cli", "del", key],
                capture_output=True,
                text=True,
                timeout=15,
            )
            deleted.append(key)
    except Exception:  # noqa: BLE001 - cleanup is best effort
        pass
    return deleted


# ---------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------
def main() -> None:
    parser = argparse.ArgumentParser(description="Alert-storm correlation evaluation (N alerts -> 1)")
    parser.add_argument("--stamp", default="")
    parser.add_argument("--out-dir", default=str(ROOT / "eval" / "results"))
    parser.add_argument("--skip-cleanup", action="store_true")
    args = parser.parse_args()

    load_env()
    os.environ.setdefault("NO_PROXY", "127.0.0.1,localhost")
    scenario = c.scenario_by_id()[SCENARIO_ID]
    rubric = yaml.safe_load((c.EVAL_DIR / "rubric.yaml").read_text(encoding="utf-8"))
    stamp = args.stamp or c.now_utc().strftime("%Y%m%dT%H%M%SZ")
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    json_path = out_dir / f"storm-{stamp}.json"
    md_path = out_dir / f"storm-{stamp}.md"
    logs_dir = ROOT / "logs" / f"storm-{stamp}"
    logs_dir.mkdir(parents=True, exist_ok=True)

    tag = stamp
    raw_topic = f"storm_raw_{tag}"
    incidents_topic = f"storm_incidents_{tag}"
    correlated_topic = f"storm_correlated_{tag}"
    actions_topic = f"storm_actions_{tag}"
    dlq_topic = f"storm_dlq_{tag}"
    redis_prefix = f"edap-storm-{tag}"

    result: dict[str, Any] = {
        "kind": "synthetic-but-real-gateway storm over a real fault (crashloop-01)",
        "label": "synthetic alert mix (1 real alert payload + 5 synthetic) through a dedicated real gateway + real aggregator; real crashloop fault active during agent diagnosis",
        "generated_at": utc_now(),
        "stamp": stamp,
        "model": os.getenv("LLM_MODEL", ""),
        "prompt_version": PROMPT_VERSION,
        "scenario": SCENARIO_ID,
        "window_seconds": WINDOW_SECONDS,
        "topics": {
            "raw": raw_topic,
            "incidents": incidents_topic,
            "correlated": correlated_topic,
            "actions": actions_topic,
            "dlq": dlq_topic,
            "redis_prefix": redis_prefix,
        },
        "ports": {
            "storm_gateway_http": GATEWAY_HTTP_PORT,
            "storm_gateway_metrics": GATEWAY_METRICS_PORT,
            "storm_aggregator_metrics": AGGREGATOR_METRICS_PORT,
        },
        "errors": [],
    }
    gateway_proc = aggregator_proc = correlator_proc = consumer_proc = None
    handles: list[Any] = []
    topics_created: list[str] = []
    started_at = c.now_utc()

    try:
        # Dedicated topics must exist before the storm gateway produces; the
        # Compose broker does not auto-create topics.
        result["topic_creation"] = create_topics(
            [
                (raw_topic, 3),
                (incidents_topic, 3),
                (correlated_topic, 3),
                (actions_topic, 3),
                (dlq_topic, 1),
            ]
        )
        c.kubectl("apply", "-f", "faults/namespace.yaml", check=True)
        c.kubectl("delete", "-f", scenario["manifest"], "--ignore-not-found", "--wait=true")
        c.kubectl("apply", "-f", scenario["manifest"], check=True)
        result["fault"] = {
            "scenario": SCENARIO_ID,
            "manifest": scenario["manifest"],
            "triggered_at": c.iso(started_at),
        }
        print(f"[storm] triggered real fault {SCENARIO_ID} ({scenario['manifest']})", flush=True)

        # --- dedicated real gateway (bin/gateway.exe) ---
        gateway_env = os.environ.copy()
        gateway_env.update(
            {
                "KAFKA_BOOTSTRAP": c.KAFKA_BOOTSTRAP,
                "RAW_TOPIC": raw_topic,
                "HTTP_ADDR": f":{GATEWAY_HTTP_PORT}",
                "METRICS_ADDR": f":{GATEWAY_METRICS_PORT}",
                "LOG_LEVEL": "INFO",
                "NO_PROXY": "127.0.0.1,localhost",
            }
        )
        gateway_proc, gateway_handle = start_proc(
            [str(ROOT / "bin" / "gateway.exe")], gateway_env, logs_dir / "gateway.log"
        )
        handles.append(gateway_handle)
        wait_http(f"http://127.0.0.1:{GATEWAY_HTTP_PORT}/healthz", timeout=30)
        print(f"[storm] storm gateway ready on :{GATEWAY_HTTP_PORT} -> {raw_topic}", flush=True)

        # --- wait for the real alert, build the 6-alert mix ---
        real_alert = c.wait_for_alert(scenario["expected_alert"], timeout=180.0, interval=4.0)
        real_event = None
        # Capture the real raw event as forwarded by Alertmanager to the live gateway
        # (optional context only; the storm gateway receives the copied real alert).
        try:
            from eval.capture import fetch_raw_events

            events = asyncio.run(
                fetch_raw_events(
                    scenario["expected_alert"],
                    started_at,
                    expect=1,
                    timeout=25.0,
                    label_filters=EXPECTED_LABEL_PREFIXES.get(SCENARIO_ID, {}),
                )
            )
            if events:
                real_event = events[0]
        except Exception as exc:  # noqa: BLE001 - context only
            result["errors"].append(f"real raw event capture: {type(exc).__name__}: {exc}")
        result["real_alert"] = {
            "labels": real_alert.get("labels"),
            "annotations": real_alert.get("annotations"),
            "state": real_alert.get("state"),
            "activeAt": real_alert.get("activeAt"),
            "live_gateway_event_id": (real_event or {}).get("event_id"),
            "live_gateway_fingerprint": (real_event or {}).get("fingerprint"),
        }
        alerts = build_alerts(real_alert)
        result["alerts"] = alerts

        # --- POST the 6 alerts through the dedicated real gateway ---
        statuses: list[dict[str, Any]] = []
        for alert in alerts:
            payload = webhook_payload(
                alert["labels"], alert["annotations"], alert["starts_at"], alertname=alert["alertname"]
            )
            status, body = _post_json(f"http://127.0.0.1:{GATEWAY_HTTP_PORT}/webhook", payload)
            statuses.append({"alert_id": alert["alert_id"], "http_status": status, "response": body[:200]})
        result["gateway_posts"] = statuses
        print(
            "[storm] posted alerts: "
            + ", ".join(f"{item['alert_id']}={item['http_status']}" for item in statuses),
            flush=True,
        )
        accepted = [item for item in statuses if 200 <= item["http_status"] < 300]
        if len(accepted) != len(alerts):
            raise RuntimeError(f"gateway rejected alerts: {statuses}")

        # --- read raw events from storm_raw ---
        raw_events = asyncio.run(
            consume_topic(raw_topic, len(alerts), timeout=45.0, group_prefix="storm-raw")
        )
        result["raw_events"] = raw_events
        alert_by_event_id: dict[str, str] = {}
        event_by_alert_key: dict[tuple[str, str], str] = {}
        for event in raw_events:
            payload = (event.get("event") if isinstance(event.get("event"), dict) else {}) or (
                event.get("payload") if isinstance(event.get("payload"), dict) else {}
            )
            payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
            labels = payload.get("labels") if isinstance(payload.get("labels"), dict) else {}
            alertname = str(payload.get("alertname") or labels.get("alertname") or "")
            pod = str(labels.get("pod") or "")
            event_id = str(event.get("event_id") or "")
            for alert in alerts:
                if alert["alertname"] == alertname and str(alert["labels"].get("pod") or "") == pod:
                    alert_by_event_id[event_id] = alert["alert_id"]
                    event_by_alert_key[(alertname, pod)] = event_id
                    alert["event_id"] = event_id
                    alert["fingerprint"] = event.get("fingerprint", "")
                    break
        result["raw_event_count"] = len(raw_events)
        result["raw_event_mapping"] = alert_by_event_id
        print(f"[storm] storm_raw events={len(raw_events)} mapped={len(alert_by_event_id)}", flush=True)
        if len(alert_by_event_id) != len(alerts):
            raise RuntimeError(
                f"could not map every alert to a raw event: mapped={alert_by_event_id}"
            )

        # --- dedicated real aggregator ---
        agg_env = os.environ.copy()
        agg_env.update(
            {
                "KAFKA_BOOTSTRAP": c.KAFKA_BOOTSTRAP,
                "RAW_TOPIC": raw_topic,
                "INCIDENTS_TOPIC": incidents_topic,
                "DLQ_TOPIC": dlq_topic,
                "GROUP_ID": f"storm-agg-{tag}",
                "REDIS_ADDR": "localhost:6380",
                "REDIS_PREFIX": redis_prefix,
                "AGGREGATION_WINDOW": "300",
                "METRICS_ADDR": f":{AGGREGATOR_METRICS_PORT}",
                "LOG_LEVEL": "INFO",
                "NO_PROXY": "127.0.0.1,19090,localhost",
            }
        )
        aggregator_proc, agg_handle = start_proc(
            [str(ROOT / "bin" / "aggregator.exe")], agg_env, logs_dir / "aggregator.log"
        )
        handles.append(agg_handle)
        wait_http(f"http://127.0.0.1:{AGGREGATOR_METRICS_PORT}/metrics", timeout=30)
        incidents = asyncio.run(
            consume_topic(incidents_topic, len(alerts), timeout=60.0, group_prefix="storm-inc")
        )
        result["incidents"] = incidents
        result["incident_count_ungrouped"] = len(incidents)
        incident_by_event_id = {
            str((item.get("event") or {}).get("event_id") or ""): item for item in incidents
        }
        alert_to_incident = {
            alert_by_event_id.get(event_id, event_id): item
            for event_id, item in incident_by_event_id.items()
            if event_id in alert_by_event_id
        }
        result["alert_to_incident"] = {
            alert_id: {
                "incident_id": item.get("incident_id"),
                "type": item.get("type"),
                "event_count": item.get("event_count"),
                "workload_key": infer_workload(item)["key"],
            }
            for alert_id, item in alert_to_incident.items()
        }
        print(f"[storm] ungrouped incidents={len(incidents)} (expected {len(alerts)})", flush=True)
        if len(incidents) != len(alerts):
            raise RuntimeError(
                f"expected {len(alerts)} ungrouped incidents, got {len(incidents)}"
            )

        # --- real correlator CLI: incidents -> correlated_incidents (120s window) ---
        correlator_env = os.environ.copy()
        correlator_env.update(
            {
                "KAFKA_BOOTSTRAP": c.KAFKA_BOOTSTRAP,
                "INCIDENTS_TOPIC": incidents_topic,
                "CORRELATED_INCIDENTS_TOPIC": correlated_topic,
                "CORRELATOR_GROUP_ID": f"correlator-storm-{tag}",
                "CORRELATION_WINDOW_SECONDS": str(WINDOW_SECONDS),
                "CORRELATOR_AUTO_OFFSET_RESET": "earliest",
                "LOG_LEVEL": "INFO",
                "NO_PROXY": "127.0.0.1,localhost",
            }
        )
        correlator_started = time.monotonic()
        correlator_proc, corr_handle = start_proc(
            [
                sys.executable,
                "-m",
                "edap.correlator",
                "--max-seconds",
                str(CORRELATOR_MAX_SECONDS),
            ],
            correlator_env,
            logs_dir / "correlator.log",
        )
        handles.append(corr_handle)
        print(
            f"[storm] correlator running (window={WINDOW_SECONDS}s; output topic {correlated_topic}); "
            "waiting for correlated incidents...",
            flush=True,
        )
        correlated = asyncio.run(
            consume_topic(correlated_topic, 3, timeout=160.0, group_prefix="storm-corr")
        )
        try:
            correlator_proc.wait(timeout=max(5.0, CORRELATOR_MAX_SECONDS - (time.monotonic() - correlator_started) + 20.0))
        except subprocess.TimeoutExpired:
            result["errors"].append("correlator did not exit after max-seconds")
        corr_elapsed = round(time.monotonic() - correlator_started, 1)
        result["correlated_incidents"] = correlated
        result["correlator"] = {
            "cmd": "python -m edap.correlator --max-seconds " + str(CORRELATOR_MAX_SECONDS),
            "input_topic": incidents_topic,
            "output_topic": correlated_topic,
            "window_seconds": WINDOW_SECONDS,
            "elapsed_seconds": corr_elapsed,
            "returncode": correlator_proc.returncode if correlator_proc else None,
        }
        print(
            f"[storm] correlated incidents={len(correlated)} in {corr_elapsed}s "
            f"(keys={[((x.get('correlation') or {}).get('group_key')) for x in correlated]})",
            flush=True,
        )
        if len(correlated) != 3:
            raise RuntimeError(f"expected 3 correlated incidents, got {len(correlated)}")

        grouping = grouping_metrics(alerts, correlated, alert_by_event_id)
        result["grouping"] = grouping
        result["ungrouped"] = {
            "alert_count": len(alerts),
            "incident_count": len(incidents),
            "storm_A_alerts": 3,
            "storm_A_incidents": len(expected_groups(alerts)[STORM_GROUP_KEY]),
            "final_tuple_unreduced": "N alerts -> N incidents (storm workload 3 -> 3)",
        }
        print(
            "[storm] grouping pairwise precision/recall="
            f"{grouping['pairwise']['precision']}/{grouping['pairwise']['recall']} "
            f"exact={grouping['group_level_exact']} storm_A={grouping['storm_A']}",
            flush=True,
        )

        # --- agent consumer path: CORRELATE=true -> correlated incidents -> actions ---
        agent_env = os.environ.copy()
        agent_env.update(
            {
                "KAFKA_BOOTSTRAP": c.KAFKA_BOOTSTRAP,
                "CORRELATE": "true",
                "CORRELATED_INCIDENTS_TOPIC": correlated_topic,
                "AGENT_GROUP_ID": f"memory-storm-agent-{tag}",
                "ACTIONS_TOPIC": actions_topic,
                "AGENT_AUTO_OFFSET_RESET": "earliest",
                "AGENT_MEMORY_ENABLED": "false",
                "AGENT_MEMORY_DIR": f".edap/memory-storm-{tag}",
                "NO_PROXY": "127.0.0.1,18065,localhost",
                "LOG_LEVEL": "INFO",
            }
        )
        storm_actions: list[dict[str, Any]] = []
        consumer_attempts: list[dict[str, Any]] = []
        for attempt in range(1, 3):
            consumer_proc, consumer_handle = start_proc(
                [sys.executable, "-m", "edap.consumer"],
                agent_env,
                logs_dir / f"agent-consumer-attempt{attempt}.log",
            )
            handles.append(consumer_handle)
            print(
                f"[storm] agent consumer attempt {attempt} (CORRELATE=true, group=memory-storm-agent-{tag}) "
                f"diagnosing correlated incidents -> {actions_topic}...",
                flush=True,
            )
            found = asyncio.run(
                consume_topic(
                    actions_topic,
                    3,
                    timeout=300.0 if attempt == 1 else 240.0,
                    group_prefix=f"storm-act-{attempt}",
                    stop_when=lambda proc=consumer_proc: proc.poll() is not None,
                )
            )
            rc = consumer_proc.poll()
            consumer_attempts.append({"attempt": attempt, "actions": len(found), "returncode": rc})
            stop_proc(consumer_proc)
            consumer_proc = None
            if len(found) >= 3:
                storm_actions = found
                break
            result["errors"].append(
                f"agent consumer attempt {attempt} produced {len(found)}/3 actions (returncode={rc}); retrying once"
            )
        result["agent_consumer_attempts"] = consumer_attempts
        result["storm_actions"] = storm_actions
        result["action_count"] = len(storm_actions)
        print(
            f"[storm] storm actions={len(storm_actions)} "
            f"(incident_types={[a.get('incident_type') for a in storm_actions]})",
            flush=True,
        )
        target_action = next(
            (
                action
                for action in storm_actions
                if ((action.get("agent") or {}).get("correlation") or {}).get("group_key")
                == STORM_WORKLOAD_KEY
            ),
            None,
        )
        if target_action is None:
            # Fallback: match incident id against the correlated storm-A incident.
            storm_a = next(
                (
                    item
                    for item in correlated
                    if ((item.get("correlation") or {}).get("group_key")) == STORM_WORKLOAD_KEY
                ),
                None,
            )
            if storm_a is not None:
                target_action = next(
                    (action for action in storm_actions if action.get("incident_id") == storm_a.get("incident_id")),
                    None,
                )
        if target_action is not None:
            result["agent"] = score_action(target_action, scenario, rubric)
        else:
            result["agent"] = None
            result["errors"].append("no consumer action found for the storm workload group")
        result["agent_consumer"] = {
            "cmd": "CORRELATE=true python -m edap.consumer",
            "group": f"memory-storm-agent-{tag}",
            "input_topic": correlated_topic,
            "actions_topic": actions_topic,
            "memory_enabled": False,
        }
        # Best-effort note on what the old live consumer did with the real alert.
        result["live_consumer_side_effect"] = _live_consumer_note(started_at)

    except Exception as exc:  # noqa: BLE001 - record then clean up
        import traceback

        traceback.print_exc()
        result["errors"].append(f"{type(exc).__name__}: {exc}")
    finally:
        # Stop processes.
        for proc in (consumer_proc, correlator_proc, aggregator_proc, gateway_proc):
            stop_proc(proc)
        for handle in handles:
            try:
                handle.close()
            except Exception:  # noqa: BLE001
                pass
        if not args.skip_cleanup:
            try:
                c.kubectl("delete", "-f", scenario["manifest"], "--ignore-not-found", "--wait=true")
                try:
                    c.wait_for_alert_clear([scenario["expected_alert"]], timeout=120.0, interval=5.0)
                except Exception as exc:  # noqa: BLE001
                    result["errors"].append(f"alert clear: {type(exc).__name__}: {exc}")
            except Exception as exc:  # noqa: BLE001
                result["errors"].append(f"fault cleanup: {type(exc).__name__}: {exc}")
            topics_created = [raw_topic, incidents_topic, correlated_topic, actions_topic, dlq_topic]
            result["cleanup"] = {
                "fault_deleted": True,
                "topics": delete_topics(topics_created),
                "redis_keys_deleted": delete_redis_prefix(redis_prefix),
            }

    result["completed_at"] = utc_now()
    json_path.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    write_markdown(result, md_path)
    print(f"wrote {json_path}\nwrote {md_path}")
    print(
        json.dumps(
            {
                "errors": result.get("errors"),
                "grouping": (result.get("grouping") or {}).get("pairwise"),
                "storm_A": (result.get("grouping") or {}).get("storm_A"),
                "agent_root_correct": (result.get("agent") or {}).get("root_cause_correct"),
                "agent_root_cause": ((result.get("agent") or {}).get("root_cause") or "")[:200],
                "agent_structured": (result.get("agent") or {}).get("structured_actions"),
            },
            ensure_ascii=False,
            indent=2,
        )
    )


def _post_json(url: str, payload: Any, timeout: float = 10.0) -> tuple[int, str]:
    data = json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        url, data=data, headers={"Content-Type": "application/json"}, method="POST"
    )
    try:
        with _OPENER.open(request, timeout=timeout) as response:
            return response.status, response.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:  # type: ignore[name-defined]
        return exc.code, exc.read().decode("utf-8", "replace")


def _live_consumer_note(started_at: Any) -> dict[str, Any]:
    """Best-effort record of the old live agent consumer's action for the real alert."""
    try:
        payload = http_json("http://127.0.0.1:18070/actions?limit=25", timeout=5.0)
        actions = payload.get("actions", []) if isinstance(payload, dict) else []
        for action in actions:
            created = str(action.get("created_at") or "")
            if action.get("incident_type") == "crashloop_backoff" and created >= c.iso(started_at):
                return {
                    "note": "the live old-prompt agent consumer also processed the real crashloop alert; its action stays on the live `actions` topic (live simulated executor, pending approval) and is separate from the storm chain",
                    "action_id": action.get("action_id"),
                    "incident_id": action.get("incident_id"),
                    "state": action.get("state"),
                    "prompt_version": ((action.get("message") or {}).get("agent") or {}).get("prompt_version"),
                    "created_at": created,
                }
        return {
            "note": "no live-consumer crashloop action observed yet at report time (it may appear later on the live `actions` topic)",
        }
    except Exception as exc:  # noqa: BLE001
        return {"note": f"could not read live executor actions: {type(exc).__name__}: {exc}"}


def write_markdown(result: dict[str, Any], path: Path) -> None:
    grouping = result.get("grouping") or {}
    pairwise = grouping.get("pairwise") or {}
    agent = result.get("agent") or {}
    lines = [
        "# Storm correlation evaluation",
        "",
        f"Generated {result.get('completed_at')} | model `{result.get('model')}` | prompt `{result.get('prompt_version')}`",
        "",
        f"**Label:** {result.get('kind')} — {result.get('label')}.",
        "",
        "## N -> 1 evidence",
        "",
        f"- Storm workload A: **3 alerts -> {grouping.get('storm_A', {}).get('correlated_incidents')} correlated incident** (ungrouped baseline: 3 incidents).",
        f"- Whole stream (storm A + controls B/C): **{result.get('raw_event_count')} alerts -> {len(result.get('correlated_incidents') or [])} correlated incidents** vs {result.get('incident_count_ungrouped')} ungrouped incidents.",
        f"- Grouping pairwise: precision **{pairwise.get('precision')}**, recall **{pairwise.get('recall')}**, F1 **{pairwise.get('f1')}** (TP={pairwise.get('true_positive_pairs')}, FP={pairwise.get('false_positive_pairs')}, FN={pairwise.get('false_negative_pairs')}); group-level exact: **{grouping.get('group_level_exact')}**.",
        "",
        "| Expected group | Alerts | Correlated incidents | Group key |",
        "|---|---:|---:|---|",
    ]
    pred = grouping.get("predicted_groups_by_key") or {}
    for group, members in (grouping.get("expected_groups") or {}).items():
        keys = [key for key, pred_members in pred.items() if set(pred_members) == set(members)]
        lines.append(
            f"| {group} | {len(members)} | {len(keys)} | {', '.join(keys) or '-'} |"
        )
    lines += [
        "",
        "## Alerts in the storm",
        "",
        "| Alert id | Provenance | Alertname | Pod | Expected group |",
        "|---|---|---|---|---|",
    ]
    for alert in result.get("alerts") or []:
        lines.append(
            f"| {alert.get('alert_id')} | {alert.get('provenance')} | {alert.get('alertname')} | "
            f"{(alert.get('labels') or {}).get('pod', '-')} | {alert.get('expected_group')} |"
        )
    lines += [
        "",
        "## Correlated incidents",
        "",
        "| Group key | Members | Event count | Alertnames | Max severity | Correlated incident id |",
        "|---|---:|---:|---|---|---|",
    ]
    for item in result.get("correlated_incidents") or []:
        corr = item.get("correlation") or {}
        lines.append(
            f"| {corr.get('group_key')} | {corr.get('member_count')} | {item.get('event_count')} | "
            f"{', '.join(corr.get('alertnames') or [])} | {item.get('severity')} | {item.get('incident_id')} |"
        )
    lines += [
        "",
        "## Agent diagnosis (real Kafka consumer, CORRELATE=true)",
        "",
    ]
    if agent:
        corr_meta = agent.get("correlation_meta") or {}
        lines += [
            f"- Consumer action: `{agent.get('action_id')}` (incident `{agent.get('incident_id')}`, type `{agent.get('incident_type')}`, prompt `{agent.get('prompt_version')}`).",
            f"- Correlation metadata in action: group=`{corr_meta.get('group_key')}`, members={corr_meta.get('member_count')}, alertnames={corr_meta.get('alertnames')}.",
            f"- Root cause correct (rubric `{SCENARIO_ID}`): **{agent.get('root_cause_correct')}**; evidence all keywords: {agent.get('evidence_all')}; citation hit: {agent.get('citation_hit')}; tools: {', '.join(agent.get('tools') or [])}; steps={agent.get('steps')}, tool_calls={agent.get('tool_calls')}.",
            f"- Structured actions: `{json.dumps(agent.get('structured_actions'), ensure_ascii=False)}`; requires_approval={agent.get('requires_approval')} (no action was executed).",
            "",
            f"**Root cause:** {agent.get('root_cause')}",
            "",
            f"**Summary:** {agent.get('summary')}",
        ]
    else:
        lines.append("- No consumer diagnosis found for the storm workload group (see errors).")
    lines += [
        "",
        "## Method / caveats",
        "",
        "- The real fault (`crashloop-01`) is real and active during the agent diagnosis; the alert mix is synthetic: only `KubePodCrashLoopFault` really fired. The other two storm alerts and the control alerts were POSTed as Alertmanager-v4 webhooks to a dedicated real `bin/gateway.exe` (`RAW_TOPIC`) → dedicated real `bin/aggregator.exe` → dedicated topics; the live stack/topics were not used for the synthetic alerts.",
        "- The real crashloop alert also went through the live Alertmanager → live gateway → live `incidents`; the live old-prompt agent consumer may add an action on the live `actions` topic (see `live_consumer_side_effect`). That is separate from the storm chain.",
        "- Grouping: `python -m edap.correlator` with a 120s first-anchor window, workload key = namespace + deployment inferred from alert labels/pod name (fallback namespace + alertname); one correlated incident per group.",
        "- The consumer ran with `CORRELATE=true` (input `correlated_incidents` topic, dedicated group, dedicated actions topic); memory was disabled for the storm run.",
        "- Synthetic-only groups B and C have no live evidence; their diagnoses (in `storm_actions`) are expected to be `insufficient_evidence`/unrelated and are not scored. Only group A (real fault) is scored.",
        "- The storm chain used dedicated topics and was cleaned up afterwards (topics/Redis prefix); logs are under `logs/storm-<stamp>/`.",
    ]
    if result.get("errors"):
        lines += ["", "## Errors", ""] + [f"- {err}" for err in result["errors"]]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
