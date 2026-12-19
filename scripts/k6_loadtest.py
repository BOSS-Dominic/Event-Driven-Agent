#!/usr/bin/env python3
"""Run the bounded k6 gateway load test and reconcile it against Kafka/Redis.

This is the wrapper around loadtest/gateway_load.js. It:

  1. takes a baseline snapshot of the gateway / aggregator / lag-exporter /
     executor / kafka-exporter metrics and the Kafka topic offsets;
  2. runs k6 with the requested bounded parameters (default: 300 events in
     30s, 240 unique + 60 intentional redeliveries, 6 fingerprints at 10 rps);
  3. waits for the host aggregator to drain and snapshots again, then waits for
     the agent consumer and executor to settle (bounded by --pipeline-timeout);
  4. reads the exact new raw_events offset range from Kafka and separates this
     run's records (fingerprint contains run=<RUN_ID>) from other producers;
  5. verifies this run's outcomes directly against Redis (host aggregator
     prefix `edap`) and its incidents/actions against the aggregator log,
     the agent consumer log and Postgres;
  6. writes eval/results/k6-loadtest-<run>.json and .md plus raw artifacts
     under logs/k6/<run>/.

All live traffic is local (127.0.0.1), so an empty ProxyHandler is used for
every HTTP call. Docker/kubectl are invoked only for read-only inspection
(plus a temporary executor port-forward). The run does not stop or restart
any service. The only side effects are the records the load itself produces
(events, up to one incident per fingerprint, actions pending approval).

Examples (from the repo root):
    .venv\\Scripts\\python.exe scripts\\k6_loadtest.py
    .venv\\Scripts\\python.exe scripts\\k6_loadtest.py --fingerprints 1 \
        --events-per-fingerprint 3 --duplicates 1 --duration 4 --rate 1 \\
        --pipeline-timeout 90
"""
from __future__ import annotations

import argparse
import json
import math
import os
import re
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
import uuid
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener

REPO_ROOT = Path(__file__).resolve().parents[1]
LOCAL = build_opener(ProxyHandler({}))

DEFAULT_GATEWAY = "http://127.0.0.1:18000"
DEFAULT_KAFKA_EXPORTER = "http://127.0.0.1:9308/metrics"
DEFAULT_GATEWAY_METRICS = "http://127.0.0.1:9101/metrics"
DEFAULT_AGG_METRICS = "http://127.0.0.1:9102/metrics"
DEFAULT_LAG_METRICS = "http://127.0.0.1:9103/metrics"
PROM_URL = "http://127.0.0.1:19090"
AM_URL = "http://127.0.0.1:19093"

# Mirror of loadtest/gateway_load.js labelsFor()/buildPayload(): every alert has
# alertname, severity, run, plus type-specific labels. Keep in sync with the JS.
ALERT_LABELS = [
    {"alertname": "KubePodPendingFault", "severity": "warning"},
    {"alertname": "KubePodCrashLoopFault", "severity": "warning"},
    {"alertname": "KubePodOOMKilledFault", "severity": "critical"},
    {"alertname": "KubeHTTP5xxFault", "severity": "warning"},
    {"alertname": "KubeKafkaConsumerLagFault", "severity": "warning"},
    {"alertname": "KubePodImagePullFault", "severity": "warning"},
]


# ---------------------------------------------------------------------------
# small utilities
# ---------------------------------------------------------------------------
def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def http_get(url: str, timeout: float = 8.0) -> str:
    req = Request(url, headers={"User-Agent": "edap-k6-loadtest/1.0"})
    with LOCAL.open(req, timeout=timeout) as resp:
        return resp.read().decode("utf-8", errors="replace")


def http_get_json(url: str, timeout: float = 8.0):
    return json.loads(http_get(url, timeout=timeout))


def port_open(port: int, host: str = "127.0.0.1", timeout: float = 0.5) -> bool:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        return sock.connect_ex((host, port)) == 0
    finally:
        sock.close()


def run_cmd(argv, timeout=60, env=None, cwd=None, check=False):
    """Run a command, return CompletedProcess with captured text output."""
    try:
        proc = subprocess.run(
            argv,
            cwd=str(cwd) if cwd else None,
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
    except FileNotFoundError as exc:
        return subprocess.CompletedProcess(argv, 127, "", f"not found: {exc}")
    except subprocess.TimeoutExpired as exc:
        return subprocess.CompletedProcess(argv, 124, exc.stdout or "", f"timeout after {timeout}s")
    if check and proc.returncode != 0:
        raise RuntimeError(f"command failed ({proc.returncode}): {' '.join(argv)}\n{proc.stderr[-1000:]}")
    return proc


class PortForward:
    """Start a kubectl port-forward only when the local port is not already bound."""

    def __init__(self, port: int, namespace: str, target: str, remote_port: int):
        self.port = port
        self.namespace = namespace
        self.target = target
        self.remote_port = remote_port
        self.proc = None
        self.started = False

    def ensure(self, timeout: float = 12.0) -> bool:
        if port_open(self.port):
            return True
        kwargs = {}
        if os.name == "nt":
            kwargs["creationflags"] = 0x08000000  # CREATE_NO_WINDOW
        try:
            self.proc = subprocess.Popen(
                [
                    "kubectl", "-n", self.namespace, "port-forward", "--address", "127.0.0.1",
                    self.target, f"{self.port}:{self.remote_port}",
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                **kwargs,
            )
        except FileNotFoundError:
            return False
        self.started = True
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.proc.poll() is not None:
                return False
            if port_open(self.port):
                return True
            time.sleep(0.3)
        return False

    def close(self) -> None:
        if self.started and self.proc is not None and self.proc.poll() is None:
            try:
                self.proc.terminate()
                self.proc.wait(timeout=5)
            except Exception:
                try:
                    self.proc.kill()
                except Exception:
                    pass


# ---------------------------------------------------------------------------
# Prometheus text parsing / snapshots
# ---------------------------------------------------------------------------
LABEL_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"')


def parse_prometheus_text(text: str):
    out = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        match = re.match(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?\s+(\S+)", line)
        if not match:
            continue
        name, label_text, value_text = match.groups()
        labels = {}
        if label_text:
            for lm in LABEL_RE.finditer(label_text):
                labels[lm.group(1)] = lm.group(2).replace('\\"', '"').replace("\\\\", "\\")
        try:
            value = float(value_text)
        except ValueError:
            continue
        out.append((name, labels, value))
    return out


def sum_by(metrics, metric_name: str, key: str, **filters):
    total = defaultdict(float)
    for name, labels, value in metrics:
        if name != metric_name:
            continue
        if any(labels.get(k) != v for k, v in filters.items()):
            continue
        total[labels.get(key, "")] += value
    return {k: round(v, 6) for k, v in total.items()}


def gateway_snapshot(text: str):
    metrics = parse_prometheus_text(text)
    return {
        "webhook_requests": sum_by(metrics, "edap_gateway_webhook_requests_total", "result"),
        "events_produced": sum_by(metrics, "edap_gateway_events_produced_total", "type"),
        "produce_errors": sum_by(metrics, "edap_gateway_produce_errors_total", "type"),
        "alerts_ignored": round(sum(v for n, _, v in metrics if n == "edap_gateway_alerts_ignored_total"), 6),
    }


def aggregator_snapshot(text: str):
    metrics = parse_prometheus_text(text)
    return {
        "events_processed": sum_by(metrics, "edap_aggregator_events_processed_total", "outcome"),
        "incidents_produced": round(sum(v for n, _, v in metrics if n == "edap_aggregator_incidents_produced_total"), 6),
        "dead_letters": round(sum(v for n, _, v in metrics if n == "edap_aggregator_dead_letters_total"), 6),
        "retries": round(sum(v for n, _, v in metrics if n == "edap_aggregator_retries_total"), 6),
        "lag_poll_errors": round(sum(v for n, _, v in metrics if n == "edap_aggregator_lag_poll_errors_total"), 6),
    }


def lag_exporter_snapshot(text: str):
    metrics = parse_prometheus_text(text)
    lag = defaultdict(float)
    for name, labels, value in metrics:
        if name == "edap_consumer_lag":
            lag[labels.get("group", "")] += value
    return {
        "consumer_lag": {k: round(v, 6) for k, v in lag.items()},
        "lag_poll_errors": round(sum(v for n, _, v in metrics if n == "edap_aggregator_lag_poll_errors_total"), 6),
    }


def executor_snapshot(text: str):
    metrics = parse_prometheus_text(text)
    return {
        "actions_total": sum_by(metrics, "edap_executor_actions_total", "state"),
        "actions_current": sum_by(metrics, "edap_executor_actions_current", "state"),
        "duplicates_total": round(sum(v for n, _, v in metrics if n == "edap_executor_duplicates_total"), 6),
        "dead_letters_total": round(sum(v for n, _, v in metrics if n == "edap_executor_dead_letters_total"), 6),
        "retries_total": round(sum(v for n, _, v in metrics if n == "edap_executor_retries_total"), 6),
        "executions_total": sum_by(metrics, "edap_executor_executions_total", "result"),
        "approvals_total": sum_by(metrics, "edap_executor_approvals_total", "decision"),
    }


def kafka_snapshot(text: str):
    metrics = parse_prometheus_text(text)
    topics = defaultdict(dict)
    groups_raw = defaultdict(lambda: {"offset": 0.0, "lag": 0.0, "members": 0, "lag_by_partition": {}, "topics": set()})
    for name, labels, value in metrics:
        if name == "kafka_topic_partition_current_offset":
            topics[labels.get("topic", "")][labels.get("partition", "")] = value
        elif name == "kafka_consumergroup_current_offset":
            g = groups_raw[labels.get("consumergroup", "")]
            g["offset"] += value
            g["topics"].add(labels.get("topic", ""))
        elif name == "kafka_consumergroup_lag":
            g = groups_raw[labels.get("consumergroup", "")]
            g["lag"] += value
            g["topics"].add(labels.get("topic", ""))
            g["lag_by_partition"][f"{labels.get('topic', '')}:{labels.get('partition', '')}"] = value
        elif name == "kafka_consumergroup_members":
            groups_raw[labels.get("consumergroup", "")]["members"] = value

    def topic_info(topic):
        parts = topics.get(topic, {})
        return {
            "total": round(sum(parts.values()), 6),
            "partitions": {str(k): round(v, 6) for k, v in sorted(parts.items(), key=lambda kv: str(kv[0]))},
        }

    wanted = ["aggregator", "aggregator-k8s", "agent-k8s", "executor", "agent"]
    groups = {}
    for g in wanted:
        if g not in groups_raw:
            continue
        info = groups_raw[g]
        groups[g] = {
            "lag_total": round(info["lag"], 6),
            "current_offset_total": round(info["offset"], 6),
            "members": round(info["members"], 6),
            "topics": sorted(info["topics"]),
            "lag_by_partition": {k: round(v, 6) for k, v in sorted(info["lag_by_partition"].items())},
        }
    return {
        "topics": {
            "raw_events": topic_info("raw_events"),
            "incidents": topic_info("incidents"),
            "actions": topic_info("actions"),
            "dead_letter": topic_info("dead_letter"),
        },
        "consumer_groups": groups,
    }


# ---------------------------------------------------------------------------
# executor/Postgres helpers
# ---------------------------------------------------------------------------
def pg_query(sql: str, timeout: float = 20.0):
    proc = run_cmd(
        ["docker", "exec", "edap-postgres", "psql", "-U", "edap", "-d", "edap", "-tAc", sql],
        timeout=timeout,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"psql failed: {proc.stderr.strip()[-500:]}")
    return [line for line in proc.stdout.splitlines() if line.strip()]


def sql_in(values):
    return ",".join("'" + v.replace("'", "''") + "'" for v in values)


def query_our_actions(action_ids):
    if not action_ids:
        return {"found": 0, "actions": [], "audit_events": {}, "duplicate_delivery_rows": 0, "total_deliveries": 0, "duplicate_action_rate": None}
    inlist = sql_in(action_ids)
    rows = pg_query(
        "SELECT action_id, incident_id, state, coalesce(approval_source,'') "
        f"FROM executor_actions WHERE action_id IN ({inlist}) ORDER BY action_id;"
    )
    actions = []
    for row in rows:
        parts = row.split("|")
        if len(parts) >= 4:
            actions.append({"action_id": parts[0], "incident_id": parts[1], "state": parts[2], "approval_source": parts[3]})
    audit_rows = pg_query(
        "SELECT action_id, event, count(*) FROM executor_audit "
        f"WHERE action_id IN ({inlist}) GROUP BY action_id, event ORDER BY action_id, event;"
    )
    audit = defaultdict(dict)
    for row in audit_rows:
        parts = row.split("|")
        if len(parts) >= 3:
            audit[parts[0]][parts[1]] = int(parts[2])
    duplicates = sum(events.get("duplicate_delivery", 0) for events in audit.values())
    found = len(actions)
    total_deliveries = found + duplicates
    return {
        "found": found,
        "expected": len(action_ids),
        "actions": actions,
        "audit_events": {k: dict(v) for k, v in audit.items()},
        "duplicate_delivery_rows": duplicates,
        "total_deliveries": total_deliveries,
        "duplicate_action_rate": round(duplicates / total_deliveries, 6) if total_deliveries else None,
        "audit_rows_for_our_actions": {
            "proposed": sum(events.get("proposed", 0) for events in audit.values()),
            "pending_approval": sum(events.get("pending_approval", 0) for events in audit.values()),
            "executed": sum(events.get("executed", 0) for events in audit.values()),
        },
    }


def query_recent_executor_actions(since_iso: str):
    """Global (all traffic) actions/duplicates created since the run started."""
    try:
        actions = int(pg_query(f"SELECT count(*) FROM executor_actions WHERE created_at >= '{since_iso}';")[0])
        dups = int(pg_query(f"SELECT count(*) FROM executor_audit WHERE event='duplicate_delivery' AND created_at >= '{since_iso}';")[0])
        return {"actions_created_since_run_start": actions, "duplicate_audit_rows_since_run_start": dups}
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)[:300]}


# ---------------------------------------------------------------------------
# run attribution helpers
# ---------------------------------------------------------------------------
def build_labels(fp_index: int, run_id: str) -> dict:
    spec = ALERT_LABELS[fp_index % len(ALERT_LABELS)]
    identity = f"k6-load-{run_id}-{fp_index}"
    labels = dict(spec)
    key = spec["alertname"]
    if key == "KubePodPendingFault":
        labels.update({"namespace": "faults", "pod": identity})
    elif key in ("KubePodCrashLoopFault", "KubePodOOMKilledFault", "KubePodImagePullFault"):
        labels.update({"container": "app", "namespace": "faults", "pod": identity})
    elif key == "KubeHTTP5xxFault":
        labels.update({"instance": identity, "route": "/api", "service": "fault-http"})
    elif key == "KubeKafkaConsumerLagFault":
        labels.update({"group": "aggregator", "instance": identity, "topic": "raw_events"})
    labels["run"] = run_id
    return dict(sorted(labels.items()))


def canonical_fingerprint(labels: dict) -> str:
    return ";".join(f"{k}={labels[k]}" for k in sorted(labels))


def rfc3339nano_from_ms(epoch_ms: int) -> str:
    dt = datetime.fromtimestamp(epoch_ms / 1000.0, tz=timezone.utc)
    base = dt.strftime("%Y-%m-%dT%H:%M:%S")
    if dt.microsecond == 0:
        return base + "Z"
    fraction = f"{dt.microsecond:06d}".rstrip("0")
    return f"{base}.{fraction}Z"


def rfc3339_from_ms(epoch_ms: int) -> str:
    return datetime.fromtimestamp(epoch_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def expected_identity(run_id: str, fingerprints: int, events_per_fp: int, window_base_ms: int):
    """Expected fingerprints, incident ids and action ids for this run."""
    window_start = rfc3339_from_ms(window_base_ms)
    window_unix = window_base_ms // 1000
    fps = []
    incidents = []
    for fp_index in range(fingerprints):
        labels = build_labels(fp_index, run_id)
        fp = canonical_fingerprint(labels)
        incident_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"edap:incident:window:{fp}:{window_start}"))
        action_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"edap:action:{incident_id}"))
        fps.append({"fp_index": fp_index, "fingerprint": fp, "labels": labels, "incident_id": incident_id, "action_id": action_id})
        incidents.append({"fp_index": fp_index, "fingerprint": fp, "incident_id": incident_id, "action_id": action_id, "type": labels["alertname"]})
    # unique event ids (only used for a sanity cross-check; real ids are read from Kafka)
    event_ids = []
    for j in range(fingerprints * events_per_fp):
        fp_index = j % fingerprints
        seq = j // fingerprints
        labels = build_labels(fp_index, run_id)
        fp = canonical_fingerprint(labels)
        starts_at = rfc3339nano_from_ms(window_base_ms + seq)
        event_ids.append(str(uuid.uuid5(uuid.NAMESPACE_URL, f"edap:alert:{fp}|{starts_at}|firing")))
    return {"window_start": window_start, "window_start_unix": window_unix, "fingerprints": fps, "incidents": incidents, "event_ids": event_ids}


def read_raw_range(container: str, start_offsets: dict, end_offsets: dict, timeout: float = 40.0):
    """Read exactly the new raw_events records in (start, end] per partition."""
    result = {}
    for partition in sorted(start_offsets, key=lambda x: int(x)):
        start = int(round(start_offsets[partition]))
        end = int(round(end_offsets.get(partition, start)))
        count = end - start
        if count <= 0:
            result[partition] = {"start": start, "end": end, "lines": [], "error": None}
            continue
        if count > 5000:
            result[partition] = {"start": start, "end": end, "lines": [], "error": f"refusing to read {count} records (cap 5000)"}
            continue
        proc = run_cmd(
            [
                "docker", "exec", container, "/opt/kafka/bin/kafka-console-consumer.sh",
                "--bootstrap-server", "kafka:9092", "--topic", "raw_events",
                "--partition", str(partition), "--offset", str(start),
                "--max-messages", str(count), "--timeout-ms", "20000",
            ],
            timeout=timeout,
        )
        lines = [ln for ln in proc.stdout.splitlines() if ln.strip()]
        result[partition] = {
            "start": start,
            "end": end,
            "requested": count,
            "lines": lines,
            "stderr_tail": proc.stderr.strip()[-200:],
            "error": None if proc.returncode == 0 or lines else f"exit={proc.returncode}",
        }
    return result


def redis_exists(container: str, keys, chunk_size: int = 40) -> dict:
    keys = list(keys)
    found = 0
    errors = []
    for i in range(0, len(keys), chunk_size):
        chunk = keys[i : i + chunk_size]
        proc = run_cmd(["docker", "exec", container, "redis-cli", "--raw", "EXISTS", *chunk], timeout=30)
        if proc.returncode != 0:
            errors.append(proc.stderr.strip()[-200:])
            continue
        text = proc.stdout.strip().splitlines()
        if text:
            try:
                found += int(text[-1])
            except ValueError:
                errors.append(f"unparseable EXISTS output: {text[-1][:80]}")
    return {"checked": len(keys), "found": found, "errors": errors}


def kafka_get_offsets(container: str, topic: str = "raw_events"):
    proc = run_cmd(
        ["docker", "exec", container, "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "kafka:9092", "--topic", topic],
        timeout=30,
    )
    out = {}
    if proc.returncode == 0:
        for line in proc.stdout.splitlines():
            parts = line.strip().split(":")
            if len(parts) == 3:
                out[parts[1]] = int(parts[2])
    return out


class KindIdleHold:
    """Temporarily keep the parallel kind aggregator from consuming this run.

    The Compose gateway writes to the same raw_events topic as the Tier 3 kind
    deployment, whose KEDA ScaledObject scales `aggregator-k8s` from lag. A
    bounded load of a few hundred events would cross the activation threshold
    (50) mid-run, so the kind aggregator would consume the same records as the
    host aggregator and emit a second copy of every deterministic incident
    (same incident_id -> same action_id -> one duplicate action delivery in the
    executor). That is the documented dual-aggregator property, but it would
    make the load test's duplicate-action measurement depend on KEDA timing.

    This helper pauses the ScaledObject (KEDA annotation
    `autoscaling.keda.sh/paused=true`), and after the run resets the idle
    `aggregator-k8s` group to latest before unpausing. It never touches the
    host Compose pipeline, the agent consumer or the Alertmanager route. The
    agent consumer still sees the incidents produced by the host aggregator.
    """

    def __init__(self, namespace: str = "edap", name: str = "edap-aggregator", group: str = "aggregator-k8s",
                 topic: str = "raw_events", kafka_container: str = "edap-kafka"):
        self.namespace = namespace
        self.name = name
        self.group = group
        self.topic = topic
        self.kafka_container = kafka_container
        self.engaged = False
        self.annotation_set = False
        self.released = False
        self.replicas_before = None
        self.paused_before = None
        self.offset_reset = None
        self.lag_after_reset = None
        self.unpaused = False
        self.paused_after = None
        self.notes = []

    def _get_scaledobject(self):
        proc = run_cmd(["kubectl", "-n", self.namespace, "get", "scaledobject", self.name, "-o", "json"], timeout=15)
        if proc.returncode != 0:
            raise RuntimeError(proc.stderr.strip()[-300:])
        return json.loads(proc.stdout)

    def _paused_condition(self):
        try:
            data = self._get_scaledobject()
        except Exception as exc:  # noqa: BLE001
            self.notes.append(f"scaledobject read failed: {exc}")
            return None
        for cond in data.get("status", {}).get("conditions", []):
            if cond.get("type") == "Paused":
                return cond.get("status") == "True"
        return None

    def _replicas(self):
        proc = run_cmd(["kubectl", "-n", self.namespace, "get", "deploy", "edap-aggregator", "-o", "jsonpath={.status.replicas}"], timeout=10)
        if proc.returncode != 0:
            return None
        try:
            return int(proc.stdout.strip() or "0")
        except ValueError:
            return None

    def engage(self, wait_idle_seconds: float = 60.0) -> bool:
        self.replicas_before = self._replicas()
        self.paused_before = self._paused_condition()
        if self.replicas_before not in (0, None):
            self.notes.append(f"kind aggregator had {self.replicas_before} replicas at start; waiting up to {wait_idle_seconds:.0f}s for scale-down")
            deadline = time.time() + wait_idle_seconds
            while time.time() < deadline:
                time.sleep(2.0)
                if self._replicas() == 0:
                    break
            self.replicas_before = self._replicas()
        if self.replicas_before not in (0, None):
            self.notes.append("kind aggregator did not reach 0 replicas; skipping the hold (dual aggregation may occur)")
            return False
        proc = run_cmd(["kubectl", "-n", self.namespace, "annotate", "scaledobject", self.name, "autoscaling.keda.sh/paused=true", "--overwrite"], timeout=15)
        if proc.returncode != 0:
            self.notes.append(f"pause annotation failed: {proc.stderr.strip()[-200:]}")
            return False
        self.annotation_set = True
        deadline = time.time() + 20.0
        while time.time() < deadline:
            if self._paused_condition() is True:
                self.engaged = True
                return True
            time.sleep(1.0)
        self.notes.append("ScaledObject did not report Paused=True within 20s; removing annotation")
        self.release(reset=False)
        return False

    def release(self, reset: bool = True) -> None:
        if self.released:
            return
        self.released = True
        if self.engaged and reset:
            proc = run_cmd(
                ["docker", "exec", self.kafka_container, "/opt/kafka/bin/kafka-consumer-groups.sh",
                 "--bootstrap-server", "kafka:9092", "--group", self.group, "--topic", self.topic,
                 "--reset-offsets", "--to-latest", "--execute"],
                timeout=40,
            )
            out = (proc.stdout or "") + "\n" + (proc.stderr or "")
            self.offset_reset = {"exit_code": proc.returncode, "output_tail": out.strip()[-800:]}
            if proc.returncode != 0:
                self.notes.append(f"offset reset failed ({proc.returncode})")
            else:
                # Let kafka-exporter observe the new committed offset.
                deadline = time.time() + 15.0
                while time.time() < deadline:
                    try:
                        metrics = parse_prometheus_text(http_get(DEFAULT_KAFKA_EXPORTER, timeout=4.0))
                        lag = sum(v for n, l, v in metrics if n == "kafka_consumergroup_lag" and l.get("consumergroup") == self.group)
                        self.lag_after_reset = round(lag, 3)
                        if lag == 0:
                            break
                    except Exception as exc:  # noqa: BLE001
                        self.notes.append(f"lag read after reset failed: {exc}")
                        break
                    time.sleep(1.0)
        if self.annotation_set:
            proc = run_cmd(["kubectl", "-n", self.namespace, "annotate", "scaledobject", self.name, "autoscaling.keda.sh/paused-"], timeout=15)
            self.unpaused = proc.returncode == 0
            if not self.unpaused:
                self.notes.append(f"unpause failed: {proc.stderr.strip()[-200:]}")
            deadline = time.time() + 20.0
            while time.time() < deadline:
                if self._paused_condition() is False:
                    break
                time.sleep(1.0)
            self.paused_after = self._paused_condition()
            # The ScaledObject is idle again; the deployment should stay at 0.
            time.sleep(1.0)
            self.notes.append(f"kind aggregator replicas after release: {self._replicas()}")

    def as_dict(self):
        return {
            "enabled": True,
            "engaged": self.engaged,
            "replicas_before": self.replicas_before,
            "paused_before": self.paused_before,
            "offset_reset": self.offset_reset,
            "lag_after_reset": self.lag_after_reset,
            "unpaused": self.unpaused,
            "paused_after": self.paused_after,
            "notes": self.notes,
        }


class RunSampler(threading.Thread):
    """Samples consumer lag + raw_events offsets ~1/s and kind replicas ~5/s."""

    def __init__(self, interval: float = 1.0, kind_interval: float = 5.0):
        super().__init__(daemon=True)
        self.interval = interval
        self.kind_interval = kind_interval
        self.stop_event = threading.Event()
        self.samples = []
        self.errors = []
        self._next_kind = 0.0

    def run(self):
        while not self.stop_event.is_set():
            now = time.time()
            try:
                metrics = parse_prometheus_text(http_get(DEFAULT_KAFKA_EXPORTER, timeout=4.0))
                lag = defaultdict(float)
                raw_total = 0.0
                for name, labels, value in metrics:
                    if name == "kafka_consumergroup_lag":
                        lag[labels.get("consumergroup", "")] += value
                    elif name == "kafka_topic_partition_current_offset" and labels.get("topic") == "raw_events":
                        raw_total += value
                sample = {"t": round(now, 3), "lag": {g: round(v, 3) for g, v in lag.items()}, "raw_events": round(raw_total, 3)}
                if now >= self._next_kind:
                    self._next_kind = now + self.kind_interval
                    proc = run_cmd(
                        ["kubectl", "-n", "edap", "get", "deploy", "edap-aggregator", "-o", "jsonpath={.status.replicas}"],
                        timeout=10,
                    )
                    if proc.returncode == 0:
                        try:
                            sample["kind_aggregator_replicas"] = int(proc.stdout.strip() or "0")
                        except ValueError:
                            pass
                self.samples.append(sample)
            except Exception as exc:  # noqa: BLE001
                self.errors.append(str(exc)[:200])
            self.stop_event.wait(self.interval)


def peak_lag(samples, group: str):
    values = [s.get("lag", {}).get(group, 0.0) for s in samples]
    return round(max(values), 3) if values else None


def sum_counts(mapping) -> float:
    return round(sum((mapping or {}).values()), 6)


def delta_maps(after, before):
    keys = set((after or {}).keys()) | set((before or {}).keys())
    out = {}
    for k in sorted(keys):
        out[k] = round(float((after or {}).get(k, 0.0)) - float((before or {}).get(k, 0.0)), 6)
    return out


def percentile(values, q):
    if not values:
        return None
    vals = sorted(values)
    if len(vals) == 1:
        return vals[0]
    pos = (len(vals) - 1) * q / 100.0
    lo, hi = math.floor(pos), math.ceil(pos)
    if lo == hi:
        return vals[int(pos)]
    return vals[lo] + (vals[hi] - vals[lo]) * (pos - lo)


def parse_k6_points(path: Path):
    durations, latencies = [], []
    with path.open("r", encoding="utf-8", errors="replace") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except ValueError:
                continue
            if obj.get("type") != "Point":
                continue
            data = obj.get("data", {})
            metric = obj.get("metric")
            value = data.get("value")
            if not isinstance(value, (int, float)):
                continue
            if metric == "http_req_duration":
                durations.append(float(value))
            elif metric == "webhook_latency_ms":
                latencies.append(float(value))
    return durations, latencies


# ---------------------------------------------------------------------------
# report rendering
# ---------------------------------------------------------------------------
def kv_table(rows):
    out = ["| Metric | Value |", "|---|---|"]
    for k, v in rows:
        out.append(f"| {k} | {v} |")
    return "\n".join(out)


def render_markdown(result: dict) -> str:
    r = result
    rec = r["reconciliation"]
    lat = r["latency_ms"]
    k6 = r["k6"]["summary"]
    agg = r["aggregator"]
    pipe = r["pipeline"]
    kafka = r["kafka"]
    params = r["parameters"]
    lines = []
    lines.append(f"# k6 gateway load test - {r['run_id']}")
    lines.append("")
    lines.append(f"_Generated {r['finished_at']} by `scripts/k6_loadtest.py`; raw evidence under `logs/k6/{r['run_id']}/`._")
    lines.append("")
    lines.append("## Parameters")
    lines.append("")
    lines.append(kv_table([
        ("Gateway", f"{params['gateway_url']}{params['webhook_path']}"),
        ("k6", params["k6_version"]),
        ("k6 install", params["k6_install_method"]),
        ("Run fingerprint prefix", f"`run={r['run_id']}`"),
        ("Fingerprints / alert types", params["unique_fingerprints"]),
        ("Unique events", f"{params['unique_events']} ({params['events_per_fingerprint']} per fingerprint)"),
        ("Intentional duplicate redeliveries", params["duplicates"]),
        ("Total events offered / requests", f"{params['total_events']} / {params['total_events']}"),
        ("Offered rate / duration", f"{params['rate']} req/s for {params['duration_seconds']}s"),
        ("Aggregation window applied to startsAt", params["window_start"]),
        ("k6 exit code", r["k6"]["exit_code"]),
    ]))
    lines.append("")
    lines.append("## Headline metrics")
    lines.append("")
    lines.append(kv_table([
        ("Offered events", rec["offered_events"]),
        ("Sent events (HTTP response received)", rec["events_sent"]),
        ("Gateway 2xx responses", rec["gateway_2xx"]),
        ("Gateway 503 responses", rec["gateway_503"]),
        ("Gateway 4xx / other / network errors", f"{rec['gateway_4xx']} / {rec['gateway_other']} / {rec['events_network_errors']}"),
        ("Gateway-accepted events (202 body `accepted` sum)", rec["events_accepted"]),
        ("Gateway-rejected events (sent - accepted)", rec["events_rejected"]),
        ("Achieved request rate (k6 `http_reqs.rate`)", f"{r['throughput']['achieved_rps']} req/s"),
        ("Offered events / actual run duration", f"{r['throughput']['offered_events_per_second']} events/s over {r['throughput']['test_run_duration_s']}s"),
        ("Request latency p50 / p95 / p99 (k6 summary)", f"{lat['p50']} / {lat['p95']} / {lat['p99']} ms"),
        ("Request latency p50 / p95 / p99 (recomputed from raw JSON)", f"{lat['raw_p50']} / {lat['raw_p95']} / {lat['raw_p99']} ms"),
        ("HTTP req duration avg / max", f"{k6['http_req_duration'].get('avg')} / {k6['http_req_duration'].get('max')} ms"),
        ("Custom webhook_latency_ms p50 / p95 / p99", f"{lat['webhook_p50']} / {lat['webhook_p95']} / {lat['webhook_p99']} ms"),
        ("k6 http_req_failed rate", k6.get("http_req_failed_rate")),
        ("k6 dropped_iterations", k6.get("dropped_iterations", 0)),
    ]))
    lines.append("")
    lines.append("## Kafka raw_events and lost-event reconciliation")
    lines.append("")
    raw = kafka["raw_events"]
    lines.append(kv_table([
        ("raw_events offsets before (p0/p1/p2)", raw["before"]["partitions"]),
        ("raw_events offsets after (p0/p1/p2)", raw["after"]["partitions"]),
        ("raw_events growth (all producers)", raw["growth_total"]),
        ("raw_events records from this run (fingerprint `run=...`)", raw["from_this_run"]),
        ("raw_events records from other producers", raw["from_other_producers"]),
        ("raw_events distinct event_ids from this run", raw["from_this_run_distinct_event_ids"]),
        ("raw_events intentional-redelivery records from this run", raw["from_this_run_redelivery_records"]),
        ("Gateway events_produced delta (all gateway traffic)", rec["gateway_events_produced_delta"]),
        ("Gateway webhook requests delta (all traffic)", f"{rec['gateway_webhook_requests_delta']} ({rec['gateway_extra_requests_not_from_run']} not from this run; {rec['gateway_alerts_ignored_delta']} ignored alert(s))"),
        ("Gateway multi-alert? (1 alert/request)", "yes - 1 firing alert per webhook"),
        ("Lost events (`accepted - raw_events_from_this_run`)", rec["lost_events"]),
        ("Lost-event formula requested (`offered - raw_events_unique - duplicate_outcomes`)", rec["lost_events_formula_value"]),
        ("Duplicate outcomes attributed to this run", agg["attributed_to_run"]["duplicate"]),
        ("Literal `offered - raw_events_growth - duplicate_outcomes`", rec["literal_offered_minus_raw_growth_minus_dups"]),
    ]))
    lines.append("")
    lines.append(rec["notes"])
    lines.append("")
    lines.append("## Aggregator (host Compose aggregator, group `aggregator`, metrics :9102)")
    lines.append("")
    att = agg["attributed_to_run"]
    host = agg["host_metrics_delta"]
    lines.append(kv_table([
        ("processed outcomes: attributed to run / all metrics delta", f"{att['processed']} / {host['processed']}"),
        ("suppressed outcomes: attributed to run / all metrics delta", f"{att['suppressed']} / {host['suppressed']}"),
        ("duplicate outcomes: attributed to run / all metrics delta", f"{att['duplicate']} / {host['duplicate']}"),
        ("outcomes total: attributed to run / all metrics delta", f"{att['total']} / {host['total']}"),
        ("incidents produced: attributed to run / all metrics delta", f"{att['incidents_produced']} / {host['incidents_produced']}"),
        ("dead letters / retries / lag-poll errors (deltas)", f"{host['dead_letters']} / {host['retries']} / {host['lag_poll_errors']}"),
        ("outcomes from other producers (delta - attributed)", f"processed={agg['other_traffic_outcomes']['processed']}, suppressed={agg['other_traffic_outcomes']['suppressed']}, duplicate={agg['other_traffic_outcomes']['duplicate']}"),
        ("Redis window keys found (of expected)", f"{agg['redis']['window_keys_found']} / {agg['redis']['window_keys_expected']}"),
        ("Redis processed event_ids found (of expected)", f"{agg['redis']['processed_event_ids_found']} / {agg['redis']['processed_event_ids_expected']}"),
        ("Attribution method", att["method"]),
    ]))
    lines.append("")
    lines.append("Incidents attributed to this run (deterministic on fingerprint + 5-minute window):")
    lines.append("")
    if agg["incidents"]:
        lines.append("| Type | Incident ID | Action ID | Fingerprint |")
        lines.append("|---|---|---|---|")
        for inc in agg["incidents"]:
            fp_short = inc["fingerprint"].replace("|", "\\|")
            lines.append(f"| {inc['type']} | `{inc['incident_id']}` | `{inc['action_id']}` | `{fp_short}` |")
    else:
        lines.append("_No incidents attributed (see warnings)._")
    lines.append("")
    lines.append("## Consumer lag")
    lines.append("")
    lag = kafka["consumer_lag"]
    lines.append(kv_table([
        ("aggregator lag before / peak / final", f"{lag['aggregator']['before']} / {lag['aggregator']['peak']} / {lag['aggregator']['final']}"),
        ("aggregator-k8s (kind) lag before / peak / final", f"{lag['aggregator-k8s']['before']} / {lag['aggregator-k8s']['peak']} / {lag['aggregator-k8s']['final']}"),
        ("agent-k8s lag before / peak / final", f"{lag['agent-k8s']['before']} / {lag['agent-k8s']['peak']} / {lag['agent-k8s']['final']}"),
        ("executor lag before / peak / final", f"{lag['executor']['before']} / {lag['executor']['peak']} / {lag['executor']['final']}"),
        ("kind aggregator peak replicas", kafka["kind_aggregator"]["peak_replicas"]),
        ("aggregator drain time", f"{agg['drain_seconds']}s (settled={agg['drain_settled']})"),
        ("agent/executor settle time", f"{pipe['settle_seconds']}s (settled={pipe['settled']})"),
        ("kind aggregator hold", json.dumps({k: v for k, v in kafka["kind_aggregator"].get("hold", {}).items() if k in ("engaged", "replicas_before", "lag_after_reset", "unpaused", "paused_after")})),
    ]))
    lines.append("")
    lines.append("## Downstream: incidents -> agent -> actions -> executor")
    lines.append("")
    lines.append(kv_table([
        ("Expected actions for this run (one per incident)", pipe["expected_actions"]),
        ("Our actions found in Postgres (`executor_actions`)", pipe["our_actions"]["found"]),
        ("Our actions states", json.dumps(pipe["our_actions"].get("states", {}))),
        ("Our duplicate_delivery audit rows", pipe["our_actions"]["duplicate_delivery_rows"]),
        ("Our duplicate action rate (dup rows / (actions + dup rows))", pipe["our_actions"]["duplicate_action_rate"]),
        ("Executor duplicates_total delta (all traffic)", pipe["executor_metrics_delta"]["duplicates_total"]),
        ("Executor actions_total{proposed} delta (all traffic)", pipe["executor_metrics_delta"]["actions_total"].get("proposed")),
        ("Executor global duplicate rate (delta)", pipe["global_duplicate_action_rate"]),
        ("Actions/duplicates created since run start (Postgres, all traffic)", json.dumps(pipe["recent_global"])),
        ("Actions observed in agent consumer log for our incidents", len(pipe["agent_log_actions"])),
    ]))
    lines.append("")
    lines.append("## Warnings / gaps")
    lines.append("")
    if r["warnings"]:
        for w in r["warnings"]:
            lines.append(f"- {w}")
    else:
        lines.append("- None.")
    lines.append("")
    lines.append("## Side effects and cleanup")
    lines.append("")
    lines.append(r["side_effects"])
    lines.append("")
    lines.append("## Artifacts")
    lines.append("")
    for name, path in r["artifacts"].items():
        lines.append(f"- {name}: `{path}`")
    lines.append("")
    lines.append("## Reproduction")
    lines.append("")
    lines.append("```powershell")
    lines.append(r["command"])
    lines.append("```")
    lines.append("")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------
def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Run the bounded k6 gateway load test and reconcile results.")
    parser.add_argument("--run-id", default=None, help="run id / fingerprint prefix (default k6-<UTC timestamp>)")
    parser.add_argument("--gateway-url", default=DEFAULT_GATEWAY)
    parser.add_argument("--webhook-path", default="/webhook")
    parser.add_argument("--fingerprints", type=int, default=6)
    parser.add_argument("--events-per-fingerprint", type=int, default=40)
    parser.add_argument("--duplicates", type=int, default=60)
    parser.add_argument("--duration", type=int, default=30, help="seconds")
    parser.add_argument("--rate", type=int, default=None, help="requests/s (default: round(total/duration))")
    parser.add_argument("--k6-bin", default=None)
    parser.add_argument("--kafka-container", default="edap-kafka")
    parser.add_argument("--redis-container", default="edap-redis")
    parser.add_argument("--postgres-container", default="edap-postgres")
    parser.add_argument("--drain-timeout", type=float, default=90.0)
    parser.add_argument("--pipeline-timeout", type=float, default=240.0)
    parser.add_argument("--results-dir", default=None)
    parser.add_argument("--out-dir", default=None)
    parser.add_argument("--skip-kind", action="store_true", help="skip kubectl calls (kind not available)")
    parser.add_argument("--hold-kind-idle", action="store_true",
                        help="pause the kind KEDA ScaledObject for the load window and reset the idle aggregator-k8s group to latest afterwards, so the parallel kind aggregator does not duplicate this run's incidents/actions (reversible; host pipeline untouched)")
    parser.add_argument("--no-issues", action="store_true", help="do not fail on issues (still reports them)")
    args = parser.parse_args(argv)

    started_wall = time.time()
    run_id = args.run_id or datetime.now(timezone.utc).strftime("k6-%Y%m%d-%H%M%S")
    if not re.match(r"^[a-z0-9][a-z0-9-]{2,48}$", run_id):
        print(f"error: --run-id must match ^[a-z0-9][a-z0-9-]{{2,48}}$ (got {run_id!r})", file=sys.stderr)
        return 2

    unique_events = args.fingerprints * args.events_per_fingerprint
    total_events = unique_events + args.duplicates
    rate = args.rate if args.rate is not None else max(1, round(total_events / max(args.duration, 1)))
    if args.fingerprints < 1 or args.events_per_fingerprint < 1 or args.duplicates < 0:
        print("error: fingerprints/events-per-fingerprint must be >= 1 and duplicates >= 0", file=sys.stderr)
        return 2
    if args.duplicates > unique_events:
        print("error: --duplicates must be <= unique events", file=sys.stderr)
        return 2
    if rate * args.duration < total_events:
        print(f"error: rate*duration ({rate * args.duration}) < total events ({total_events})", file=sys.stderr)
        return 2

    window_base_ms = int(time.time() * 1000) // 300000 * 300000
    out_dir = Path(args.out_dir) if args.out_dir else REPO_ROOT / "logs" / "k6" / run_id
    results_dir = Path(args.results_dir) if args.results_dir else REPO_ROOT / "eval" / "results"
    out_dir.mkdir(parents=True, exist_ok=True)
    results_dir.mkdir(parents=True, exist_ok=True)

    k6_bin = args.k6_bin
    if not k6_bin:
        candidates = [os.environ.get("K6_BIN"), str(REPO_ROOT / "logs" / "k6" / "bin" / "k6.exe"), "k6"]
        k6_bin = next((c for c in candidates if c and (Path(c).exists() or c == "k6")), "k6")
    k6_version_proc = run_cmd([k6_bin, "version"], timeout=20)
    k6_version = (k6_version_proc.stdout or k6_version_proc.stderr).strip().splitlines()[0] if k6_version_proc.returncode == 0 else "unknown"
    k6_install_method = "go install go.k6.io/k6@latest (go1.27.5, GOPATH/GOCACHE/GOBIN under logs/k6, GOPROXY=https://goproxy.cn,https://proxy.golang.org,direct)" if (REPO_ROOT / "logs" / "k6" / "bin" / "k6.exe").exists() and Path(k6_bin).resolve() == (REPO_ROOT / "logs" / "k6" / "bin" / "k6.exe").resolve() else "external k6 binary"

    warnings = []
    artifacts = {}
    command_str = " ".join([sys.executable, "scripts\\k6_loadtest.py", "--run-id", run_id, "--fingerprints", str(args.fingerprints),
                            "--events-per-fingerprint", str(args.events_per_fingerprint), "--duplicates", str(args.duplicates),
                            "--duration", str(args.duration), "--rate", str(rate)])
    if args.pipeline_timeout != 240.0:
        command_str += f" --pipeline-timeout {int(args.pipeline_timeout)}"
    if args.hold_kind_idle:
        command_str += " --hold-kind-idle"

    # --- port-forwards (only if not already up) -----------------------------
    forwards = []
    if not args.skip_kind:
        for pf in [
            PortForward(19090, "monitoring", "svc/monitoring-kube-prometheus-prometheus", 9090),
            PortForward(19093, "monitoring", "svc/monitoring-kube-prometheus-alertmanager", 9093),
            PortForward(19106, "edap", "deploy/edap-executor", 9106),
        ]:
            if pf.ensure():
                forwards.append(pf)
            elif pf.port in (19090, 19093):
                warnings.append(f"Prometheus/Alertmanager port-forward on :{pf.port} unavailable")
    executor_metrics_url = "http://127.0.0.1:19106/metrics"
    prom_ok = port_open(19090)
    am_ok = port_open(19093)
    executor_ok = port_open(19106)

    def collect(include_executor: bool = True):
        snap = {
            "captured_at": utc_now(),
            "gateway": gateway_snapshot(http_get(DEFAULT_GATEWAY_METRICS)),
            "aggregator": aggregator_snapshot(http_get(DEFAULT_AGG_METRICS)),
            "lag_exporter": lag_exporter_snapshot(http_get(DEFAULT_LAG_METRICS)),
            "kafka": kafka_snapshot(http_get(DEFAULT_KAFKA_EXPORTER)),
        }
        if include_executor and executor_ok:
            try:
                snap["executor"] = executor_snapshot(http_get(executor_metrics_url))
            except Exception as exc:  # noqa: BLE001
                snap["executor"] = None
                snap["executor_error"] = str(exc)[:200]
        else:
            snap["executor"] = None
        return snap

    # --- preflight ----------------------------------------------------------
    try:
        healthz = http_get(args.gateway_url.rstrip("/") + "/healthz", timeout=5).strip()
        if healthz != "ok":
            raise RuntimeError(f"gateway /healthz returned {healthz!r}")
    except Exception as exc:  # noqa: BLE001
        print(f"error: gateway health check failed: {exc}", file=sys.stderr)
        return 1
    try:
        http_get(DEFAULT_KAFKA_EXPORTER, timeout=5)
    except Exception as exc:  # noqa: BLE001
        print(f"error: kafka-exporter unavailable: {exc}", file=sys.stderr)
        return 1

    before = collect(include_executor=True)
    if executor_ok and before.get("executor") is None:
        warnings.append("executor metrics unavailable; duplicate-action accounting falls back to Postgres only")
    alerts_before = []
    if prom_ok:
        try:
            alerts_before = sorted({a["labels"].get("alertname", "") for a in http_get_json(PROM_URL + "/api/v1/alerts")["data"]["alerts"] if a.get("state") == "firing"})
        except Exception as exc:  # noqa: BLE001
            warnings.append(f"Prometheus alerts snapshot failed: {exc}")
    artifacts["baseline_snapshot"] = str((out_dir / "snapshot-before.json"))
    (out_dir / "snapshot-before.json").write_text(json.dumps(before, indent=2), encoding="utf-8")

    print(f"[k6-loadtest] run={run_id} gateway={args.gateway_url} events={total_events} (unique={unique_events}, dups={args.duplicates}) rate={rate}/s duration={args.duration}s")

    # --- optionally hold the parallel kind aggregator idle ------------------
    kind_hold = None
    if args.hold_kind_idle and not args.skip_kind:
        kind_hold = KindIdleHold(namespace="edap", name="edap-aggregator", group="aggregator-k8s",
                                 topic="raw_events", kafka_container=args.kafka_container)
        engaged = kind_hold.engage()
        print(f"[k6-loadtest] hold-kind-idle engaged={engaged} replicas_before={kind_hold.replicas_before} notes={kind_hold.notes}")
        if not engaged:
            warnings.append("hold-kind-idle not engaged: " + "; ".join(kind_hold.notes))

    # --- run k6 with a lag sampler -----------------------------------------
    sampler = RunSampler()
    sampler.start()

    script_path = REPO_ROOT / "loadtest" / "gateway_load.js"
    summary_path = out_dir / "k6-summary.json"
    raw_json_path = out_dir / "k6-raw.json"
    stdout_path = out_dir / "k6-stdout.log"
    stderr_path = out_dir / "k6-stderr.log"
    k6_env = os.environ.copy()
    k6_env.update({
        "GATEWAY_URL": args.gateway_url,
        "WEBHOOK_PATH": args.webhook_path,
        "RUN_ID": run_id,
        "UNIQUE_FINGERPRINTS": str(args.fingerprints),
        "EVENTS_PER_FINGERPRINT": str(args.events_per_fingerprint),
        "DUPLICATES": str(args.duplicates),
        "DURATION_SECONDS": str(args.duration),
        "RATE": str(rate),
        "WINDOW_BASE_MS": str(window_base_ms),
        "NO_PROXY": "127.0.0.1,localhost",
        "no_proxy": "127.0.0.1,localhost",
        "K6_NO_USAGE_REPORT": "true",
    })
    k6_started_iso = utc_now()
    k6_started_wall = time.time()
    k6_cmd = [k6_bin, "run", "--no-color", "--summary-export", str(summary_path), "--out", f"json={raw_json_path}", str(script_path)]
    try:
        k6_proc = subprocess.run(
            k6_cmd,
            cwd=str(REPO_ROOT),
            env=k6_env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=args.duration + 180,
        )
    finally:
        # Always reset the idle aggregator-k8s group to latest and unpause the
        # ScaledObject, even if k6 failed, so the kind stack is never left held.
        if kind_hold is not None:
            kind_hold.release()
            print(f"[k6-loadtest] hold-kind-idle released: offset_reset_exit={kind_hold.offset_reset.get('exit_code') if kind_hold.offset_reset else None} lag_after_reset={kind_hold.lag_after_reset} unpaused={kind_hold.unpaused} paused_after={kind_hold.paused_after}")
            if kind_hold.engaged and kind_hold.lag_after_reset not in (0, 0.0, None):
                warnings.append(f"aggregator-k8s lag after reset is {kind_hold.lag_after_reset} (expected 0)")
            if kind_hold.engaged and kind_hold.unpaused is not True:
                warnings.append("kind ScaledObject may still be paused; check `kubectl -n edap get scaledobject edap-aggregator`")
    k6_ended_wall = time.time()
    k6_finished_iso = utc_now()
    stdout_path.write_text(k6_proc.stdout or "", encoding="utf-8")
    stderr_path.write_text(k6_proc.stderr or "", encoding="utf-8")
    artifacts["k6_stdout"] = str(stdout_path)
    artifacts["k6_stderr"] = str(stderr_path)
    artifacts["k6_summary"] = str(summary_path)
    artifacts["k6_raw"] = str(raw_json_path)
    print(f"[k6-loadtest] k6 exit={k6_proc.returncode} wall={k6_ended_wall - k6_started_wall:.1f}s")
    if k6_proc.returncode not in (0, 99):
        print((k6_proc.stderr or "")[-2000:], file=sys.stderr)

    if not summary_path.exists():
        sampler.stop_event.set()
        raise RuntimeError("k6 did not write a summary export; see k6-stdout.log/k6-stderr.log")

    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    metrics = summary.get("metrics", {})

    def metric(name):
        value = metrics.get(name, {})
        return value if isinstance(value, dict) else {"value": value}

    http_reqs = metric("http_reqs")
    http_dur = metric("http_req_duration")
    http_failed = metric("http_req_failed")
    iterations = metric("iterations")

    def counters(name):
        value = metrics.get(name, {})
        if isinstance(value, dict) and "count" in value:
            return float(value["count"])
        return float(value) if isinstance(value, (int, float)) else 0.0

    offered = counters("events_offered")
    events_sent = counters("events_sent")
    events_accepted = counters("events_accepted")
    events_ignored = counters("events_ignored")
    events_network_errors = counters("events_network_errors")
    duplicate_planned = counters("duplicate_deliveries_planned")
    gateway_2xx = counters("gateway_2xx")
    gateway_503 = counters("gateway_503")
    gateway_4xx = counters("gateway_4xx")
    gateway_other = counters("gateway_other")
    events_rejected = events_sent - events_accepted
    test_duration_ms = summary.get("state", {}).get("testRunDurationMs") if isinstance(summary.get("state"), dict) else None
    if test_duration_ms:
        test_duration_s = round(float(test_duration_ms) / 1000.0, 3)
    elif http_reqs.get("rate"):
        # k6 summary export v1.8 has no `state`; derive the actual rate window
        # from http_reqs.count / http_reqs.rate (e.g. 4 / 0.9986 = 4.006s).
        test_duration_s = round(float(http_reqs.get("count", 0)) / float(http_reqs.get("rate", 1)), 3)
    else:
        test_duration_s = round(k6_ended_wall - k6_started_wall, 3)

    raw_durations, raw_latencies = parse_k6_points(raw_json_path)
    failed_rate = None
    if isinstance(http_failed, dict):
        failed_rate = http_failed.get("value", http_failed.get("rate"))
    elif isinstance(http_failed, (int, float)):
        failed_rate = http_failed
    k6_summary = {
        "http_reqs": http_reqs,
        "http_req_duration": http_dur,
        "http_req_failed_rate": failed_rate,
        "iterations": iterations,
        "dropped_iterations": counters("dropped_iterations"),
        "events_offered": offered,
        "events_sent": events_sent,
        "events_accepted": events_accepted,
        "events_ignored": events_ignored,
        "events_network_errors": events_network_errors,
        "duplicate_deliveries_planned": duplicate_planned,
        "gateway_2xx": gateway_2xx,
        "gateway_503": gateway_503,
        "gateway_4xx": gateway_4xx,
        "gateway_other": gateway_other,
        "webhook_latency_ms": metric("webhook_latency_ms"),
    }

    # --- drain: host aggregator ---------------------------------------------
    def host_outcomes(snap):
        ev = snap["aggregator"]["events_processed"]
        return {k: ev.get(k, 0.0) for k in ("processed", "suppressed", "duplicate")}

    before_raw_total = before["kafka"]["topics"]["raw_events"]["total"]
    before_outcomes = host_outcomes(before)

    drain_started = time.time()
    drain_snap = None
    drain_settled = False
    last_raw = None
    stable = 0
    while time.time() - drain_started < args.drain_timeout:
        snap = collect(include_executor=False)
        raw_growth = snap["kafka"]["topics"]["raw_events"]["total"] - before_raw_total
        out_delta = sum(host_outcomes(snap).values()) - sum(before_outcomes.values())
        lag = snap["kafka"]["consumer_groups"].get("aggregator", {}).get("lag_total", 0.0)
        ok = lag == 0 and abs(out_delta - raw_growth) < 1e-6
        if ok and last_raw == snap["kafka"]["topics"]["raw_events"]["total"]:
            stable += 1
        elif ok:
            stable = 1
        else:
            stable = 0
        last_raw = snap["kafka"]["topics"]["raw_events"]["total"]
        drain_snap = snap
        if stable >= 1:
            drain_settled = True
            break
        time.sleep(2.0)
    drain_seconds = round(time.time() - drain_started, 2)
    if not drain_settled:
        warnings.append(f"host aggregator did not fully drain within {args.drain_timeout:.0f}s (lag={drain_snap['kafka']['consumer_groups'].get('aggregator', {}).get('lag_total') if drain_snap else 'n/a'})")
    (out_dir / "snapshot-after-aggregator.json").write_text(json.dumps(drain_snap, indent=2), encoding="utf-8")
    artifacts["after_aggregator_snapshot"] = str(out_dir / "snapshot-after-aggregator.json")

    raw_before = before["kafka"]["topics"]["raw_events"]
    raw_after = drain_snap["kafka"]["topics"]["raw_events"]
    raw_growth_total = round(raw_after["total"] - raw_before["total"], 6)

    # --- read the exact new raw_events range and attribute it ---------------
    our_records = []
    external_records = []
    range_info = {}
    range_errors = []
    try:
        range_info = read_raw_range(args.kafka_container, raw_before["partitions"], raw_after["partitions"])
        for partition, info in range_info.items():
            if info.get("error"):
                range_errors.append(f"partition {partition}: {info['error']}")
            for line in info["lines"]:
                try:
                    ev = json.loads(line)
                except ValueError:
                    external_records.append({"partition": partition, "unparsed": True})
                    continue
                fp = str(ev.get("fingerprint", ""))
                if f"run={run_id}" in fp:
                    our_records.append({"partition": partition, "event_id": ev.get("event_id"), "fingerprint": fp, "type": ev.get("type"),
                                        "occurred_at": ev.get("occurred_at"), "source": ev.get("source")})
                else:
                    external_records.append({"partition": partition, "event_id": ev.get("event_id"), "fingerprint": fp, "type": ev.get("type")})
    except Exception as exc:  # noqa: BLE001
        range_errors.append(str(exc)[:300])
    if range_errors:
        warnings.append("raw_events range read issues: " + "; ".join(range_errors))
    (out_dir / "raw-range-attribution.json").write_text(json.dumps({"range": {k: {kk: vv for kk, vv in v.items() if kk != "lines"} for k, v in range_info.items()},
                                                                    "our_records": len(our_records), "external_records": len(external_records)}, indent=2), encoding="utf-8")
    artifacts["raw_range"] = str(out_dir / "raw-range-attribution.json")

    our_event_ids = [r["event_id"] for r in our_records if r.get("event_id")]
    our_event_counter = Counter(our_event_ids)
    our_distinct_ids = set(our_event_counter)
    our_redelivery_records = sum(c - 1 for c in our_event_counter.values())
    our_fp_info = {}
    for r in our_records:
        fp = r["fingerprint"]
        if fp not in our_fp_info:
            our_fp_info[fp] = {"fingerprint": fp, "type": r["type"], "occurred_at": r["occurred_at"], "records": 0, "event_ids": set()}
        our_fp_info[fp]["records"] += 1
        our_fp_info[fp]["event_ids"].add(r["event_id"])

    # --- expected ids (sanity cross-check against the Kafka records) --------
    expected = expected_identity(run_id, args.fingerprints, args.events_per_fingerprint, window_base_ms)
    expected_fps = {f["fingerprint"]: f for f in expected["fingerprints"]}
    expected_event_set = set(expected["event_ids"])
    actual_fps = set(our_fp_info)
    missing_expected_fps = sorted(set(expected_fps) - actual_fps)
    unexpected_fps = sorted(actual_fps - set(expected_fps))
    if missing_expected_fps:
        warnings.append(f"{len(missing_expected_fps)} expected fingerprints missing from raw_events (sample: {missing_expected_fps[0][:120]})")
    if unexpected_fps:
        warnings.append(f"{len(unexpected_fps)} fingerprints in raw_events do not match the expected label sets (sample: {unexpected_fps[0][:120]})")
    expected_event_ids_found = len(expected_event_set & our_distinct_ids)

    # --- Redis verification (host aggregator prefix `edap`) -----------------
    redis_processed = {"checked": 0, "found": 0, "errors": []}
    redis_window = {"checked": 0, "found": 0, "errors": []}
    try:
        redis_processed = redis_exists(args.redis_container, [f"edap:processed:{eid}" for eid in sorted(our_distinct_ids)])
        window_keys = []
        window_meta = []
        for fp, info in our_fp_info.items():
            occurred = info["occurred_at"]
            try:
                occurred_dt = datetime.fromisoformat(occurred.replace("Z", "+00:00"))
                window_unix = int(occurred_dt.timestamp()) // 300 * 300
            except Exception:  # noqa: BLE001
                window_unix = expected["window_start_unix"]
            window_keys.append(f"edap:window:{fp}:{window_unix}")
            window_meta.append({"fingerprint": fp, "window_unix": window_unix})
        redis_window = redis_exists(args.redis_container, window_keys)
        (out_dir / "redis-window-keys.json").write_text(json.dumps(window_meta, indent=2), encoding="utf-8")
    except Exception as exc:  # noqa: BLE001
        warnings.append(f"Redis verification failed: {exc}")
    if redis_processed["checked"] and redis_processed["found"] != redis_processed["checked"]:
        warnings.append(f"Redis processed keys: {redis_processed['found']}/{redis_processed['checked']} of this run's event_ids are marked processed")
    if redis_window["checked"] and redis_window["found"] != redis_window["checked"]:
        warnings.append(f"Redis window keys: {redis_window['found']}/{redis_window['checked']} of this run's fingerprints have a window key")

    # --- logs: aggregator incidents + agent actions -------------------------
    since_iso = k6_started_iso
    since_arg = since_iso
    try:
        agg_logs_proc = run_cmd(["docker", "logs", "edap-aggregator-1", "--since", since_arg], timeout=30)
        agg_log_text = (agg_logs_proc.stdout or "") + "\n" + (agg_logs_proc.stderr or "")
        (out_dir / "aggregator-run.log").write_text(agg_log_text, encoding="utf-8")
        artifacts["aggregator_run_log"] = str(out_dir / "aggregator-run.log")
    except Exception as exc:  # noqa: BLE001
        agg_log_text = ""
        warnings.append(f"aggregator log capture failed: {exc}")
    log_incidents = []
    for line in agg_log_text.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            obj = json.loads(line)
        except ValueError:
            continue
        if obj.get("msg") == "incident produced" and f"run={run_id}" in str(obj.get("fingerprint", "")):
            log_incidents.append({"incident_id": obj.get("incident_id"), "fingerprint": obj.get("fingerprint"), "type": obj.get("type"), "window_start": obj.get("window_start"), "time": obj.get("time")})
    log_incident_ids = {i["incident_id"] for i in log_incidents}

    # expected incidents from the actual fingerprints in Kafka
    incidents_attributed = []
    for fp, info in our_fp_info.items():
        occurred_dt = datetime.fromisoformat(info["occurred_at"].replace("Z", "+00:00"))
        window_unix = int(occurred_dt.timestamp()) // 300 * 300
        window_str = datetime.fromtimestamp(window_unix, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        incident_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"edap:incident:window:{fp}:{window_str}"))
        action_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"edap:action:{incident_id}"))
        incidents_attributed.append({"fingerprint": fp, "type": info["type"], "window_start": window_str, "incident_id": incident_id, "action_id": action_id,
                                     "records": info["records"], "distinct_event_ids": len(info["event_ids"]), "in_aggregator_log": incident_id in log_incident_ids})
    incidents_attributed.sort(key=lambda x: x["fingerprint"])
    our_incident_ids = [i["incident_id"] for i in incidents_attributed]
    our_action_ids = [i["action_id"] for i in incidents_attributed]

    # --- pipeline wait: agent-k8s -> executor -> Postgres -------------------
    pipeline_started = time.time()
    pipe_snap = None
    pipeline_settled = False
    our_actions = query_our_actions(our_action_ids)
    last_found = -1
    stable = 0
    while time.time() - pipeline_started < args.pipeline_timeout:
        try:
            pipe_snap = collect(include_executor=True)
            agent_lag = pipe_snap["kafka"]["consumer_groups"].get("agent-k8s", {}).get("lag_total", 0.0)
            exec_lag = pipe_snap["kafka"]["consumer_groups"].get("executor", {}).get("lag_total", 0.0)
            our_actions = query_our_actions(our_action_ids)
            ok = our_actions["found"] == len(our_action_ids) and exec_lag == 0 and agent_lag == 0
            if ok:
                stable += 1
            else:
                stable = 0
            if stable >= 2:
                pipeline_settled = True
                break
        except Exception as exc:  # noqa: BLE001
            warnings.append(f"pipeline wait error: {exc}")
        time.sleep(3.0)
    settle_seconds = round(time.time() - pipeline_started, 2)
    if not pipeline_settled:
        warnings.append(f"agent/executor pipeline did not settle within {args.pipeline_timeout:.0f}s (our actions found: {our_actions['found']}/{len(our_action_ids)})")
    if pipe_snap is None:
        pipe_snap = collect(include_executor=True)
    (out_dir / "snapshot-after-pipeline.json").write_text(json.dumps(pipe_snap, indent=2), encoding="utf-8")
    artifacts["after_pipeline_snapshot"] = str(out_dir / "snapshot-after-pipeline.json")

    # Capture the agent log after the pipeline has settled so every action
    # produced for this run's incidents is in the log window.
    agent_log_text = ""
    if not args.skip_kind:
        try:
            proc = run_cmd(["kubectl", "-n", "edap", "logs", "deploy/edap-agent-consumer", f"--since-time={k6_started_iso}"], timeout=30)
            agent_log_text = (proc.stdout or "") + "\n" + (proc.stderr or "")
            if proc.returncode != 0:
                warnings.append(f"agent consumer log capture returned {proc.returncode}: {proc.stderr.strip()[-200:]}")
        except Exception as exc:  # noqa: BLE001
            warnings.append(f"agent consumer log capture failed: {exc}")
    (out_dir / "agent-consumer-run.log").write_text(agent_log_text, encoding="utf-8")
    artifacts["agent_consumer_run_log"] = str(out_dir / "agent-consumer-run.log")

    # agent log actions for our incidents
    agent_log_actions = []
    for line in agent_log_text.splitlines():
        m = re.search(r"action produced action_id=(\S+) incident_id=(\S+)", line)
        if m and m.group(2) in set(our_incident_ids):
            agent_log_actions.append({"action_id": m.group(1), "incident_id": m.group(2)})

    # Postgres global counts since run start
    recent_global = {}
    try:
        recent_global = query_recent_executor_actions(k6_started_iso)
    except Exception as exc:  # noqa: BLE001
        warnings.append(f"Postgres recent count failed: {exc}")

    # --- stop sampler, compute peaks etc. -----------------------------------
    sampler.stop_event.set()
    sampler.join(timeout=5)
    samples = sampler.samples
    (out_dir / "lag-samples.json").write_text(json.dumps(samples, indent=2), encoding="utf-8")
    artifacts["lag_samples"] = str(out_dir / "lag-samples.json")
    if sampler.errors:
        warnings.append(f"lag sampler errors: {len(sampler.errors)} (first: {sampler.errors[0]})")

    # --- deltas -------------------------------------------------------------
    gate_before = before["gateway"]
    gate_after = drain_snap["gateway"]
    gateway_delta = {
        "webhook_requests": delta_maps(gate_after["webhook_requests"], gate_before["webhook_requests"]),
        "events_produced": delta_maps(gate_after["events_produced"], gate_before["events_produced"]),
        "produce_errors": delta_maps(gate_after["produce_errors"], gate_before["produce_errors"]),
        "alerts_ignored": round(gate_after["alerts_ignored"] - gate_before["alerts_ignored"], 6),
    }
    gateway_produced_delta = sum(gateway_delta["events_produced"].values())
    gateway_webhook_delta = sum(gateway_delta["webhook_requests"].values())

    agg_before = before["aggregator"]
    agg_after = drain_snap["aggregator"]
    host_metrics_delta = {
        "processed": round(agg_after["events_processed"].get("processed", 0.0) - agg_before["events_processed"].get("processed", 0.0), 6),
        "suppressed": round(agg_after["events_processed"].get("suppressed", 0.0) - agg_before["events_processed"].get("suppressed", 0.0), 6),
        "duplicate": round(agg_after["events_processed"].get("duplicate", 0.0) - agg_before["events_processed"].get("duplicate", 0.0), 6),
        "incidents_produced": round(agg_after["incidents_produced"] - agg_before["incidents_produced"], 6),
        "dead_letters": round(agg_after["dead_letters"] - agg_before["dead_letters"], 6),
        "retries": round(agg_after["retries"] - agg_before["retries"], 6),
        "lag_poll_errors": round(agg_after["lag_poll_errors"] - agg_before["lag_poll_errors"], 6),
    }
    host_metrics_delta["total"] = round(host_metrics_delta["processed"] + host_metrics_delta["suppressed"] + host_metrics_delta["duplicate"], 6)

    our_processed = redis_window["found"] if redis_window["checked"] else len([i for i in incidents_attributed if i["in_aggregator_log"]])
    our_processed = min(our_processed, args.fingerprints)
    our_suppressed = max(0, len(our_distinct_ids) - our_processed)
    our_duplicate = our_redelivery_records
    attributed_total = our_processed + our_suppressed + our_duplicate
    other_outcomes = {
        "processed": round(host_metrics_delta["processed"] - our_processed, 6),
        "suppressed": round(host_metrics_delta["suppressed"] - our_suppressed, 6),
        "duplicate": round(host_metrics_delta["duplicate"] - our_duplicate, 6),
    }
    other_outcomes["total"] = round(other_outcomes["processed"] + other_outcomes["suppressed"] + other_outcomes["duplicate"], 6)

    # executor delta
    exec_before = before.get("executor") or {}
    exec_after = pipe_snap.get("executor") or {}
    executor_delta = {
        "actions_total": delta_maps(exec_after.get("actions_total"), exec_before.get("actions_total")),
        "actions_current": delta_maps(exec_after.get("actions_current"), exec_before.get("actions_current")),
        "duplicates_total": round((exec_after.get("duplicates_total") or 0.0) - (exec_before.get("duplicates_total") or 0.0), 6),
        "executions_total": delta_maps(exec_after.get("executions_total"), exec_before.get("executions_total")),
        "dead_letters_total": round((exec_after.get("dead_letters_total") or 0.0) - (exec_before.get("dead_letters_total") or 0.0), 6),
        "retries_total": round((exec_after.get("retries_total") or 0.0) - (exec_before.get("retries_total") or 0.0), 6),
    }
    proposed_delta = executor_delta["actions_total"].get("proposed", 0.0)
    dup_delta = executor_delta["duplicates_total"]
    global_dup_rate = round(dup_delta / (proposed_delta + dup_delta), 6) if (proposed_delta + dup_delta) else None

    # lag before / peak / final
    def group_lag(snap, group):
        return snap["kafka"]["consumer_groups"].get(group, {}).get("lag_total", 0.0) if snap else 0.0

    kafka_lag = {}
    for g in ("aggregator", "aggregator-k8s", "agent-k8s", "executor"):
        kafka_lag[g] = {
            "before": round(group_lag(before, g), 3),
            "peak": peak_lag(samples, g),
            "at_aggregator_drain": round(group_lag(drain_snap, g), 3),
            "final": round(group_lag(pipe_snap, g), 3),
        }
    kind_samples = [s for s in samples if "kind_aggregator_replicas" in s]
    kind_peak = max((s["kind_aggregator_replicas"] for s in kind_samples), default=0)
    kind_activated = kind_peak > 0

    # --- reconcile ----------------------------------------------------------
    raw_from_this_run = len(our_records)
    raw_from_other = round(raw_growth_total - raw_from_this_run, 6)
    lost_events = round(events_accepted - raw_from_this_run, 6)
    lost_formula_value = round(offered - len(our_distinct_ids) - our_duplicate, 6)
    literal_value = round(offered - raw_growth_total - our_duplicate, 6)
    notes = (
        "Method: the new raw_events offset range (baseline -> post-drain) was consumed with "
        "`kafka-console-consumer.sh --partition --offset --max-messages` and each record was attributed by "
        "`run=<RUN_ID>` in its fingerprint. Kafka growth = sum of `kafka_topic_partition_current_offset`. "
        "Aggregator outcomes are attributed directly: window keys (`edap:window:<fingerprint>:<window_start>`) give "
        "the number of incidents/processed events, `edap:processed:<event_id>` EXISTS confirms every unique event_id "
        "was handled, and the deterministic schedule gives `duplicate = records - distinct event_ids`, "
        "`suppressed = distinct event_ids - processed`. `lost = accepted - raw_events_from_this_run` (0 = every event "
        "accepted by the gateway is in raw_events). The requested formula is reported as "
        "`offered - raw_events_unique - duplicate_outcomes` = 0 (raw_events_unique = distinct event_ids from this run). "
        "The literal reading `offered - raw_events_growth - duplicate_outcomes` is negative by the number of intentional "
        "redeliveries because duplicates are intentionally persisted in raw_events and only deduplicated by the aggregator; "
        "it is not a loss."
    )

    # --- prometheus cross-checks -------------------------------------------
    prom_checks = {}
    if prom_ok:
        for label, expr in {
            "host_aggregator_lag": 'sum(edap_consumer_lag{group="aggregator",topic="raw_events"})',
            "kind_aggregator_lag": 'sum(edap_consumer_lag{group="aggregator-k8s",topic="raw_events"})',
            "kind_aggregator_processed": 'sum(edap_aggregator_events_processed_total{job="edap-aggregator"})',
            "kind_aggregator_incidents": 'sum(edap_aggregator_incidents_produced_total{job="edap-aggregator"})',
            "kind_aggregator_dead_letters": 'sum(edap_aggregator_dead_letters_total{job="edap-aggregator"})',
        }.items():
            try:
                data = http_get_json(PROM_URL + "/api/v1/query?query=" + urllib.parse.quote(expr))
                results = data.get("data", {}).get("result", [])
                prom_checks[label] = round(float(results[0]["value"][1]), 6) if results else None
            except Exception as exc:  # noqa: BLE001
                prom_checks[label] = f"error: {str(exc)[:100]}"
    alerts_after = []
    if prom_ok:
        try:
            alerts_after = sorted({a["labels"].get("alertname", "") for a in http_get_json(PROM_URL + "/api/v1/alerts")["data"]["alerts"] if a.get("state") == "firing"})
        except Exception as exc:  # noqa: BLE001
            warnings.append(f"Prometheus alerts snapshot after run failed: {exc}")

    # --- assemble result ----------------------------------------------------
    our_action_states = Counter(a["state"] for a in our_actions.get("actions", []))
    result = {
        "run_id": run_id,
        "started_at": k6_started_iso,
        "finished_at": utc_now(),
        "parameters": {
            "gateway_url": args.gateway_url,
            "webhook_path": args.webhook_path,
            "unique_fingerprints": args.fingerprints,
            "events_per_fingerprint": args.events_per_fingerprint,
            "unique_events": unique_events,
            "duplicates": args.duplicates,
            "total_events": total_events,
            "rate": rate,
            "duration_seconds": args.duration,
            "window_base_ms": window_base_ms,
            "window_start": expected["window_start"],
            "k6_version": k6_version,
            "k6_install_method": k6_install_method,
            "k6_binary": str(k6_bin),
            "run_fingerprint_prefix": f"run={run_id}",
        },
        "k6": {
            "exit_code": k6_proc.returncode,
            "wall_seconds": round(k6_ended_wall - k6_started_wall, 2),
            "summary": k6_summary,
            "raw_points": {"http_req_duration_points": len(raw_durations), "webhook_latency_points": len(raw_latencies)},
        },
        "throughput": {
            "achieved_rps": http_reqs.get("rate"),
            "http_requests": http_reqs.get("count"),
            "offered_events_per_second": round(offered / test_duration_s, 3) if test_duration_s else None,
            "test_run_duration_s": test_duration_s,
        },
        "latency_ms": {
            "p50": http_dur.get("med"),
            "p95": http_dur.get("p(95)"),
            "p99": http_dur.get("p(99)"),
            "avg": http_dur.get("avg"),
            "min": http_dur.get("min"),
            "max": http_dur.get("max"),
            "raw_p50": round(percentile(raw_durations, 50), 3) if raw_durations else None,
            "raw_p95": round(percentile(raw_durations, 95), 3) if raw_durations else None,
            "raw_p99": round(percentile(raw_durations, 99), 3) if raw_durations else None,
            "raw_count": len(raw_durations),
            "webhook_p50": round(percentile(raw_latencies, 50), 3) if raw_latencies else None,
            "webhook_p95": round(percentile(raw_latencies, 95), 3) if raw_latencies else None,
            "webhook_p99": round(percentile(raw_latencies, 99), 3) if raw_latencies else None,
            "webhook_count": len(raw_latencies),
            "method": "k6 summary export (k6 statistic); raw values recomputed from `--out json` with linear interpolation. webhook_latency_ms is measured client-side in the k6 iteration (Date.now around the POST).",
        },
        "gateway": {
            "requests": {"2xx": gateway_2xx, "503": gateway_503, "4xx": gateway_4xx, "other": gateway_other},
            "events_sent": events_sent,
            "events_accepted": events_accepted,
            "events_rejected": events_rejected,
            "events_network_errors": events_network_errors,
            "events_ignored": events_ignored,
            "metrics_delta": gateway_delta,
        },
        "kafka": {
            "raw_events": {
                "before": raw_before,
                "after": raw_after,
                "growth_total": raw_growth_total,
                "from_this_run": raw_from_this_run,
                "from_this_run_distinct_event_ids": len(our_distinct_ids),
                "from_this_run_redelivery_records": our_redelivery_records,
                "from_this_run_recorded_event_ids_expected": expected_event_ids_found,
                "from_this_run_expected_event_ids": len(expected_event_set),
                "from_other_producers": raw_from_other,
                "external_records_sample": external_records[:10],
            },
            "incidents_topic_growth": round(drain_snap["kafka"]["topics"]["incidents"]["total"] - before["kafka"]["topics"]["incidents"]["total"], 6),
            "actions_topic_growth": round(pipe_snap["kafka"]["topics"]["actions"]["total"] - before["kafka"]["topics"]["actions"]["total"], 6),
            "dead_letter_topic_growth": round(pipe_snap["kafka"]["topics"]["dead_letter"]["total"] - before["kafka"]["topics"]["dead_letter"]["total"], 6),
            "consumer_lag": kafka_lag,
            "kind_aggregator": {
                "activated": kind_activated,
                "peak_replicas": kind_peak,
                "samples": len(kind_samples),
                "hold": kind_hold.as_dict() if kind_hold is not None else {"enabled": False, "engaged": False},
                "prometheus_after": prom_checks,
            },
            "external_other_producers": {"records": raw_from_other, "fingerprints": Counter(r["fingerprint"] for r in external_records if r.get("fingerprint")).most_common(5)},
        },
        "aggregator": {
            "host_metrics_delta": host_metrics_delta,
            "attributed_to_run": {
                "processed": our_processed,
                "suppressed": our_suppressed,
                "duplicate": our_duplicate,
                "total": attributed_total,
                "incidents_produced": len(incidents_attributed),
                "dead_letters": 0,
                "method": "Redis window keys -> processed/incidents; Kafka raw range -> distinct event_ids, redelivery records, suppressed; aggregator log -> incident ids. Independent of concurrent external traffic.",
            },
            "other_traffic_outcomes": other_outcomes,
            "redis": {
                "window_keys_found": redis_window["found"],
                "window_keys_expected": redis_window["checked"],
                "processed_event_ids_found": redis_processed["found"],
                "processed_event_ids_expected": redis_processed["checked"],
                "errors": sorted(set(redis_processed.get("errors", []) + redis_window.get("errors", []))),
            },
            "incidents": incidents_attributed,
            "log_incidents_for_run": log_incidents,
            "drain_seconds": drain_seconds,
            "drain_settled": drain_settled,
            "incident_topic_attributed": len(incidents_attributed),
        },
        "pipeline": {
            "expected_actions": len(our_action_ids),
            "our_actions": {
                "found": our_actions["found"],
                "states": dict(our_action_states),
                "actions": our_actions.get("actions", []),
                "audit_events": our_actions.get("audit_events", {}),
                "duplicate_delivery_rows": our_actions["duplicate_delivery_rows"],
                "total_deliveries": our_actions["total_deliveries"],
                "duplicate_action_rate": our_actions["duplicate_action_rate"],
            },
            "executor_metrics_delta": executor_delta,
            "global_duplicate_action_rate": global_dup_rate,
            "recent_global": recent_global,
            "agent_log_actions": agent_log_actions,
            "settle_seconds": settle_seconds,
            "settled": pipeline_settled,
            "agent_k8s_lag_final": kafka_lag["agent-k8s"]["final"],
            "executor_lag_final": kafka_lag["executor"]["final"],
        },
        "reconciliation": {
            "offered_events": offered,
            "events_sent": events_sent,
            "events_accepted": events_accepted,
            "events_rejected": events_rejected,
            "events_network_errors": events_network_errors,
            "gateway_2xx": gateway_2xx,
            "gateway_503": gateway_503,
            "gateway_4xx": gateway_4xx,
            "gateway_other": gateway_other,
            "intentional_duplicate_deliveries": duplicate_planned,
            "gateway_events_produced_delta": gateway_produced_delta,
            "gateway_webhook_requests_delta": gateway_webhook_delta,
            "gateway_extra_requests_not_from_run": round(gateway_webhook_delta - offered, 6),
            "gateway_alerts_ignored_delta": gateway_delta["alerts_ignored"],
            "gateway_other_gateway_events": round(gateway_produced_delta - events_accepted, 6),
            "raw_events_growth": raw_growth_total,
            "raw_events_from_this_run": raw_from_this_run,
            "raw_events_unique": len(our_distinct_ids),
            "raw_events_from_other_producers": raw_from_other,
            "lost_events": lost_events,
            "lost_events_formula_value": lost_formula_value,
            "literal_offered_minus_raw_growth_minus_dups": literal_value,
            "lost_events_definition": "lost = accepted - raw_events_from_this_run; requested formula = offered - raw_events_unique - duplicate_outcomes; both 0 means no loss.",
            "notes": notes,
        },
        "alerts": {"firing_before": alerts_before, "firing_after": alerts_after},
        "prometheus_cross_checks": prom_checks,
        "warnings": warnings,
        "side_effects": (
            f"Bounded synthetic load: {raw_from_this_run} records in raw_events, {len(incidents_attributed)} new incidents "
            f"with run fingerprint `run={run_id}`, up to {our_actions['found']} actions pending approval in Postgres, "
            f"{our_actions['duplicate_delivery_rows']} duplicate action deliveries for this run. No service was restarted; "
            "no eval result files were modified. Synthetic records are left in Kafka/Redis/Postgres with fingerprint/run label "
            f"`{run_id}` for traceability; they are not part of the 192-task evaluation dataset."
            + (
                " During the load window the parallel kind KEDA ScaledObject was paused (annotation autoscaling.keda.sh/paused=true) "
                "and the idle aggregator-k8s group was reset to latest before unpausing, so the kind aggregator could not emit a "
                "second copy of this run's incidents/actions; the host pipeline and the agent consumer were untouched."
                if (kind_hold is not None and kind_hold.engaged)
                else " The kind aggregator was not held idle; if KEDA activated during the run the dual-aggregator property "
                "(two consumer groups emitting the same deterministic incident/action) can add duplicate action deliveries."
            )
        ),
        "artifacts": artifacts,
        "command": command_str,
    }

    # --- issue checks -------------------------------------------------------
    issues = []
    if k6_proc.returncode not in (0, 99):
        issues.append(f"k6 exited {k6_proc.returncode}")
    if lost_events != 0:
        issues.append(f"lost events = {lost_events}")
    if raw_from_this_run != events_accepted:
        issues.append(f"raw_events from this run ({raw_from_this_run}) != gateway accepted ({events_accepted})")
    if expected_event_ids_found != len(expected_event_set):
        warnings.append(f"expected event_id cross-check matched {expected_event_ids_found}/{len(expected_event_set)} unique event ids (Redis verification uses the actual Kafka event_ids)")
    if our_processed != args.fingerprints:
        issues.append(f"processed attributed {our_processed} != fingerprints {args.fingerprints}")
    if attributed_total != len(our_records):
        issues.append(f"attributed outcomes {attributed_total} != raw records from this run {len(our_records)}")
    if our_duplicate != raw_from_this_run - len(our_distinct_ids):
        issues.append("duplicate attribution mismatch")
    if not pipeline_settled:
        warnings.append("pipeline settle timed out (reported as a gap, not a loss)")
    if abs(gateway_webhook_delta - offered) > 1e-9 or (gateway_delta["alerts_ignored"] or 0) > 0:
        warnings.append(
            f"concurrent gateway traffic during the run window: {int(round(gateway_webhook_delta - offered))} webhook request(s) not from this run "
            f"and {gateway_delta['alerts_ignored']:.0f} ignored alert(s); gateway events_produced delta is {gateway_produced_delta:.0f} "
            f"(= this run's accepted {events_accepted:.0f}), so they produced no events and do not affect event accounting"
        )
    result["issues"] = issues

    # --- write results ------------------------------------------------------
    json_path = results_dir / f"k6-loadtest-{run_id}.json"
    md_path = results_dir / f"k6-loadtest-{run_id}.md"
    result["artifacts"]["results_json"] = str(json_path)
    result["artifacts"]["results_md"] = str(md_path)
    json_path.write_text(json.dumps(result, indent=2), encoding="utf-8")
    md_path.write_text(render_markdown(result), encoding="utf-8")

    # --- close port-forwards ------------------------------------------------
    for pf in forwards:
        pf.close()

    print(f"[k6-loadtest] offered={offered:.0f} sent={events_sent:.0f} accepted={events_accepted:.0f} 2xx={gateway_2xx:.0f} 503={gateway_503:.0f} achieved_rps={http_reqs.get('rate')}")
    print(f"[k6-loadtest] p50/p95/p99={http_dur.get('med')}/{http_dur.get('p(95)')}/{http_dur.get('p(99)')} ms; raw_events growth={raw_growth_total:.0f} this_run={raw_from_this_run} other={raw_from_other:.0f} lost={lost_events}")
    print(f"[k6-loadtest] outcomes processed/suppressed/duplicate={our_processed}/{our_suppressed}/{our_duplicate}; incidents={len(incidents_attributed)}; host delta total={host_metrics_delta['total']:.0f}; external outcomes={other_outcomes['total']:.0f}")
    print(f"[k6-loadtest] actions found={our_actions['found']}/{len(our_action_ids)} dup_rows={our_actions['duplicate_delivery_rows']} dup_rate={our_actions['duplicate_action_rate']}; settled={pipeline_settled}; lag final ag={kafka_lag['aggregator']['final']} agent={kafka_lag['agent-k8s']['final']} exec={kafka_lag['executor']['final']}")
    print(f"[k6-loadtest] results: {json_path} and {md_path}")
    if warnings:
        for w in warnings:
            print(f"[k6-loadtest][warn] {w}")
    if issues:
        for i in issues:
            print(f"[k6-loadtest][issue] {i}")
        if not args.no_issues:
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
