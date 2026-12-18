"""Replay captured real raw events through the real Go aggregator.

For each arm this builds/produces all captured raw events to a fresh Kafka
topic, runs the real aggregator process (same code as the production
aggregator), and consumes the resulting incidents:

  * aggregation ON  -> AGGREGATION_WINDOW=300 (one incident per fingerprint/window)
  * aggregation OFF -> AGGREGATION_WINDOW=0   (one incident per raw event/event_id)

The resulting incidents are the inputs to the 4-arm agent evaluation
(RAG on/off x aggregation on/off).

Run:
    .venv\\Scripts\\python -m eval.replay
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import shutil
import subprocess
import time
import urllib.request
import uuid
from pathlib import Path
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from eval import common as c

GO_FALLBACK = Path(r"C:\Users\19223\AppData\Local\Programs\GoToolchain\Go\bin\go.exe")


def go_binary() -> str:
    candidate = shutil.which("go") or str(GO_FALLBACK)
    if not Path(candidate).exists():
        raise RuntimeError("go binary not found; set GO_BIN")
    return candidate


def build_aggregator() -> Path:
    binary = c.ROOT / "bin" / "aggregator-eval.exe"
    if binary.exists():
        return binary
    binary.parent.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    env["PATH"] = str(Path(go_binary()).parent) + os.pathsep + env.get("PATH", "")
    env["GOCACHE"] = str(c.ROOT / "logs" / "gocache")
    env["TMP"] = env["TEMP"] = str(c.ROOT / "logs" / "tmp")
    result = subprocess.run(
        [go_binary(), "build", "-ldflags=-s -w", "-o", str(binary), "./cmd/aggregator"],
        cwd=str(c.ROOT),
        env=env,
        text=True,
        capture_output=True,
        timeout=300,
    )
    if result.returncode != 0:
        raise RuntimeError(f"aggregator build failed: {result.stderr[-1500:]}")
    return binary


async def produce(topic: str, events: list[dict[str, Any]]) -> None:
    producer = AIOKafkaProducer(
        bootstrap_servers=[c.KAFKA_BOOTSTRAP],
        acks="all",
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda key: str(key).encode("utf-8"),
    )
    await producer.start()
    try:
        for event in events:
            await producer.send_and_wait(
                topic, value=event, key=event.get("fingerprint", event.get("event_id", ""))
            )
    finally:
        await producer.stop()


async def consume(topic: str, expected: int, timeout: float = 60.0) -> list[dict[str, Any]]:
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=[c.KAFKA_BOOTSTRAP],
        group_id=f"eval-replay-{uuid.uuid4().hex[:8]}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    await consumer.start()
    incidents: list[dict[str, Any]] = []
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline and len(incidents) < expected:
            try:
                record = await asyncio.wait_for(consumer.getone(), timeout=1.0)
            except asyncio.TimeoutError:
                continue
            try:
                incident = json.loads(record.value)
            except Exception:
                continue
            incidents.append(incident)
        # Allow a short grace period to observe any extra/unexpected incidents.
        grace_deadline = time.monotonic() + 2.0
        while time.monotonic() < grace_deadline:
            try:
                record = await asyncio.wait_for(consumer.getone(), timeout=0.5)
            except asyncio.TimeoutError:
                break
            try:
                incidents.append(json.loads(record.value))
            except Exception:
                pass
    finally:
        await consumer.stop()
    return incidents


def wait_metrics(port: int, timeout: float = 20.0) -> None:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with opener.open(f"http://127.0.0.1:{port}/metrics", timeout=1.5) as response:
                if response.status == 200:
                    return
        except Exception:
            time.sleep(0.5)
    raise TimeoutError(f"aggregator metrics port {port} not ready")


def load_captured(
    capture_dir: Path,
) -> tuple[list[dict[str, Any]], dict[str, str], dict[str, str], dict[str, int]]:
    scenarios = c.load_scenarios()["scenarios"]
    events: list[dict[str, Any]] = []
    fingerprint_to_scenario: dict[str, str] = {}
    event_id_to_scenario: dict[str, str] = {}
    counts: dict[str, int] = {}
    for scenario in scenarios:
        scenario_id = scenario["id"]
        path = capture_dir / scenario_id / "raw_events.json"
        if not path.exists():
            print(f"WARNING: no capture for {scenario_id}", flush=True)
            continue
        data = c.read_json(path)
        raw_events = data.get("raw_events", [])
        if not raw_events:
            print(f"WARNING: empty raw_events for {scenario_id}", flush=True)
            continue
        counts[scenario_id] = len(raw_events)
        for event in raw_events:
            events.append(event)
            event_id_to_scenario[event["event_id"]] = scenario_id
            fingerprint_to_scenario[event["fingerprint"]] = scenario_id
        fingerprint_to_scenario[data["fingerprint"]] = scenario_id
    return events, event_id_to_scenario, fingerprint_to_scenario, counts


async def run_arm(
    arm: str,
    events: list[dict[str, Any]],
    event_id_to_scenario: dict[str, str],
    fingerprint_to_scenario: dict[str, str],
    counts: dict[str, int],
) -> dict[str, Any]:
    tag = f"{arm}-{uuid.uuid4().hex[:6]}"
    raw_topic = f"eval_raw_{tag}"
    incident_topic = f"eval_incidents_{tag}"
    dlq_topic = f"eval_dlq_{tag}"
    metrics_port = 19117 if arm == "on" else 19118
    window = "300" if arm == "on" else "0"
    binary = build_aggregator()
    env = os.environ.copy()
    env.update(
        {
            "KAFKA_BOOTSTRAP": c.KAFKA_BOOTSTRAP,
            "RAW_TOPIC": raw_topic,
            "INCIDENTS_TOPIC": incident_topic,
            "DLQ_TOPIC": dlq_topic,
            "GROUP_ID": f"eval-agg-{tag}",
            "REDIS_ADDR": "localhost:6380",
            "REDIS_PREFIX": f"edap-eval-{tag}",
            "AGGREGATION_WINDOW": window,
            "METRICS_ADDR": f":{metrics_port}",
            "RETRY_MAX_ATTEMPTS": "3",
            "RETRY_BASE_BACKOFF": "100ms",
            "RETRY_DELAY": "200ms",
            "LOG_LEVEL": "INFO",
        }
    )
    # Produce BEFORE starting the aggregator. kafka-go's reader in the
    # aggregator does not recover if the raw topic does not exist when it first
    # joins; with StartOffset=FirstOffset, pre-existing records are consumed.
    await produce(raw_topic, events)
    log_path = c.ROOT / "logs" / f"eval-replay-{tag}.log"
    handle = open(log_path, "w", encoding="utf-8")
    process = subprocess.Popen(
        [str(binary)], env=env, stdout=handle, stderr=subprocess.STDOUT
    )
    try:
        wait_metrics(metrics_port)
        time.sleep(0.5)
        if process.poll() is not None:
            raise RuntimeError(
                f"aggregator exited early with code {process.returncode}; log: "
                f"{log_path.read_text(encoding='utf-8', errors='replace')[-1500:]}"
            )
        if arm == "on":
            expected = len(counts)  # one incident per scenario/fingerprint
        else:
            expected = sum(counts.values())  # one incident per raw event
        print(f"[replay:{arm}] produced {len(events)} events; expecting {expected} incidents", flush=True)
        incidents = await consume(incident_topic, expected, timeout=75.0)
        print(f"[replay:{arm}] consumed {len(incidents)} incidents", flush=True)
    finally:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
        handle.close()

    grouped: dict[str, list[dict[str, Any]]] = {scenario_id: [] for scenario_id in counts}
    unmapped = 0
    for incident in incidents:
        # The incident carries the first triggering raw event. Map by event_id
        # first: scenarios that share an alertname/labels (e.g. lag-01/lag-02 and
        # http5xx-01/http5xx-02) have the same fingerprint, but their event_ids
        # and windows are distinct.
        event_id = (incident.get("event") or {}).get("event_id")
        scenario_id = event_id_to_scenario.get(event_id) or fingerprint_to_scenario.get(
            incident.get("fingerprint", "")
        )
        if scenario_id is None:
            unmapped += 1
            continue
        grouped.setdefault(scenario_id, []).append(incident)
    for scenario_id, items in grouped.items():
        items.sort(key=lambda item: (item.get("window_start", ""), item.get("incident_id", "")))

    # Verify counts, but keep the real data even if a scenario is short.
    mismatches = {
        scenario_id: {"events": counts[scenario_id], "incidents": len(grouped[scenario_id])}
        for scenario_id in counts
        if (len(grouped[scenario_id]) != counts[scenario_id] if arm == "off" else len(grouped[scenario_id]) != 1)
    }
    return {
        "arm": arm,
        "aggregation_window_seconds": int(window),
        "raw_topic": raw_topic,
        "incidents_topic": incident_topic,
        "produced_events": len(events),
        "consumed_incidents": len(incidents),
        "unmapped_incidents": unmapped,
        "raw_event_counts": counts,
        "mismatches": mismatches,
        "scenarios": grouped,
    }


async def main() -> None:
    parser = argparse.ArgumentParser(description="Replay captured raw events through the real aggregator")
    parser.add_argument(
        "--capture-dir", default=str(c.DATA_DIR / "capture"), help="capture data directory"
    )
    parser.add_argument(
        "--out-dir", default=str(c.DATA_DIR / "replay"), help="where to write incidents JSON"
    )
    args = parser.parse_args()
    c.load_env()
    capture_dir = Path(args.capture_dir)
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    events, event_id_to_scenario, fingerprint_to_scenario, counts = load_captured(capture_dir)
    print(f"loaded {len(events)} raw events from {len(counts)} scenarios", flush=True)
    result: dict[str, Any] = {"captured_scenarios": sorted(counts), "raw_event_counts": counts}
    for arm in ("on", "off"):
        data = await run_arm(arm, events, event_id_to_scenario, fingerprint_to_scenario, counts)
        c.write_json(out_dir / f"incidents_{arm}.json", data)
        result[arm] = {
            "produced_events": data["produced_events"],
            "consumed_incidents": data["consumed_incidents"],
            "unmapped_incidents": data["unmapped_incidents"],
            "mismatches": data["mismatches"],
        }
    c.write_json(out_dir / "replay_summary.json", result)
    print(json.dumps(result, indent=2), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
