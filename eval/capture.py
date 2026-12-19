"""Capture one real fault run per scenario for the EDAP evaluation.

For each scenario this script:
  1. triggers the real fault through the real pipeline (kind manifest, fault-http
     load, lag burst/consumer stop, or vLLM load);
  2. waits for the expected Prometheus alert and the real gateway -> raw_events
     delivery;
  3. re-posts two additional firing notifications for the same alert through the
     real Alertmanager-webhook path (same labels/fingerprint, fresh startsAt, so
     a new event_id) to simulate repeated alert notifications for the
     aggregation-on/off comparison;
  4. saves all real raw events for the scenario and cleans the fault up.

Run from the repo root with the venv Python:
    .venv\\Scripts\\python -m eval.capture --only pending-01
    .venv\\Scripts\\python -m eval.capture
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import subprocess
import sys
import time
import uuid
from datetime import timedelta
from pathlib import Path
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from eval import common as c

REPEATS = 2  # + original = 3 raw events per scenario

# Scenarios that share an alertname must only accept events for their own
# resource. Otherwise a delayed Alertmanager notification from the previous
# scenario (e.g. crashloop-01's bad-command pod arriving while crashloop-02 is
# starting) contaminates the capture; this actually happened on 2026-12-19.
EXPECTED_LABEL_PREFIXES: dict[str, dict[str, str]] = {
    "pending-01": {"pod": "pending-cpu"},
    "pending-02": {"pod": "pending-selector"},
    "crashloop-01": {"pod": "crashloop-bad-command"},
    "crashloop-02": {"pod": "crashloop-dependency"},
    "oom-01": {"pod": "oomkilled"},
    "oom-02": {"pod": "oom-memory-growth"},
    "imagepull-01": {"pod": "imagepull-bad-tag"},
    "imagepull-02": {"pod": "imagepull-registry"},
    "pvc-01": {"persistentvolumeclaim": "pvc-pending-no-class"},
    "pvc-02": {"persistentvolumeclaim": "pvc-rwx-no-provisioner"},
}


async def fetch_raw_events(
    alertname: str,
    not_before,
    *,
    fingerprint: str | None = None,
    label_filters: dict[str, str] | None = None,
    exclude_event_ids: set[str] | None = None,
    expect: int = 1,
    timeout: float = 25.0,
) -> list[dict[str, Any]]:
    """Read raw_events from the beginning and return matching events."""
    exclude = exclude_event_ids or set()
    consumer = AIOKafkaConsumer(
        "raw_events",
        bootstrap_servers=[c.KAFKA_BOOTSTRAP],
        group_id=f"eval-capture-{uuid.uuid4().hex[:8]}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    await consumer.start()
    found: list[dict[str, Any]] = []
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline and len(found) < expect:
            try:
                record = await asyncio.wait_for(consumer.getone(), timeout=1.0)
            except asyncio.TimeoutError:
                continue
            try:
                event = json.loads(record.value)
            except Exception:
                continue
            if event.get("payload", {}).get("alertname") != alertname:
                continue
            if label_filters:
                labels = event.get("payload", {}).get("labels", {})
                if any(
                    not str(labels.get(key, "")).startswith(prefix)
                    for key, prefix in label_filters.items()
                ):
                    continue
            if event.get("event_id") in exclude:
                continue
            if fingerprint is not None and event.get("fingerprint") != fingerprint:
                continue
            try:
                occurred = c.parse_ts(event["occurred_at"])
                if occurred < not_before - timedelta(seconds=2):
                    continue
                # Exclude sample payloads with future timestamps (scripts/examples
                # use 2026-12-19T10:00:00Z) from earlier tests; real alerts occur now.
                if occurred > c.now_utc() + timedelta(seconds=90):
                    continue
            except Exception:
                continue
            found.append(event)
    finally:
        await consumer.stop()
    return found


def start_load(script: str, log_name: str, args: list[str]) -> subprocess.Popen:
    log_path = c.ROOT / "logs" / log_name
    log_path.parent.mkdir(parents=True, exist_ok=True)
    handle = open(log_path, "w", encoding="utf-8")
    proc = subprocess.Popen(
        [sys.executable, str(c.ROOT / "scripts" / script), *args],
        cwd=str(c.ROOT),
        stdout=handle,
        stderr=subprocess.STDOUT,
    )
    proc._eval_log_handle = handle  # type: ignore[attr-defined]
    return proc


def stop_process(proc: subprocess.Popen | None) -> None:
    if proc is None:
        return
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
    handle = getattr(proc, "_eval_log_handle", None)
    if handle is not None:
        handle.close()


def send_duplicate_notifications(original: dict[str, Any]) -> tuple[int, int]:
    payload = original.get("payload", {})
    base = c.parse_ts(payload.get("starts_at") or original["occurred_at"])
    codes: list[int] = []
    for offset in range(1, REPEATS + 1):
        envelope = c.alertmanager_webhook_from_raw(
            original, starts_at=base + timedelta(seconds=offset)
        )
        status, _ = c.gateway_post(envelope)
        codes.append(status)
    return (codes[0] if codes else 0, codes[-1] if codes else 0)


class ScenarioRun:
    def __init__(self, scenario: dict[str, Any], data_dir: Path):
        self.scenario = scenario
        self.data_dir = data_dir
        self.load_proc: subprocess.Popen | None = None
        self.mode_changed = False
        self.aggregator_stopped = False
        self.aggregator_throttled = False
        self.alertname = scenario["expected_alert"]
        self.trigger_kind = scenario["trigger"]
        self.label_filters = EXPECTED_LABEL_PREFIXES.get(scenario["id"], {})
        self.captured: dict[str, Any] | None = None

    async def trigger(self) -> None:
        trigger = self.trigger_kind
        manifest = self.scenario.get("manifest")
        if trigger == "k8s_manifest":
            c.kubectl("apply", "-f", manifest, check=True)
        elif trigger == "fault_http_backend_timeout":
            c.http_json(
                f"{c.FAULT_HTTP_URL}/admin/mode?mode=timeout",
                method="POST",
                payload={},
            )
            self.mode_changed = True
            self.load_proc = start_load(
                "http_load.py",
                f"eval-{self.scenario['id']}.log",
                ["--rate", "10", "--duration", "600"],
            )
        elif trigger == "fault_http_retry_storm":
            c.http_json(
                f"{c.FAULT_HTTP_URL}/admin/mode?mode=retry_storm",
                method="POST",
                payload={},
            )
            self.mode_changed = True
            self.load_proc = start_load(
                "http_load.py",
                f"eval-{self.scenario['id']}.log",
                ["--rate", "10", "--duration", "600"],
            )
        elif trigger == "stop_aggregator_and_publish_events":
            c.compose("stop", "aggregator", check=True)
            self.aggregator_stopped = True
            payload = json.loads(
                (c.ROOT / "scripts/examples/alertmanager-pod-pending.json").read_text(
                    encoding="utf-8"
                )
            )
            for _ in range(101):
                c.gateway_post(payload)
        elif trigger == "burst_events_while_aggregator_alive":
            # Throttle the real aggregator to 1% CPU, then send 160 unique alert
            # notifications through the real gateway. The consumer is alive but
            # too slow, so real lag builds.
            c.run(["docker", "update", "--cpus", "0.01", "edap-aggregator-1"], check=True)
            self.aggregator_throttled = True
            base = json.loads(
                (c.ROOT / "scripts/examples/alertmanager-pod-pending.json").read_text(
                    encoding="utf-8"
                )
            )
            # 800 unique alerts keep lag above the alert threshold for long
            # enough even when the 1% CPU throttle drains the backlog quickly
            # (500 events once fired; on 2026-12-19 the 30s `for` was missed).
            for index in range(800):
                payload = json.loads(json.dumps(base))
                payload["alerts"][0]["labels"]["pod"] = f"lag-burst-{index:03d}"
                payload["alerts"][0]["fingerprint"] = f"lag-burst-{index:03d}"
                payload["alerts"][0]["startsAt"] = c.iso(c.now_utc())
                c.gateway_post(payload)
        elif trigger == "vllm_high_concurrency_load":
            self.load_proc = start_load(
                "vllm_load.py",
                f"eval-{self.scenario['id']}.log",
                [
                    "--concurrency",
                    "64",
                    "--prompt-chars",
                    "300",
                    "--max-tokens",
                    "128",
                    "--duration",
                    "600",
                ],
            )
        elif trigger == "vllm_long_context_load":
            self.load_proc = start_load(
                "vllm_load.py",
                f"eval-{self.scenario['id']}.log",
                [
                    # 48 concurrent long unique prompts: 32 run, 16 wait on
                    # capacity, KV-cache usage ~91% (probed 2026-12-19), TTFT
                    # P95 ~7.3s and the alert fires.
                    "--concurrency",
                    "48",
                    "--prompt-chars",
                    "8000",
                    "--max-tokens",
                    "256",
                    "--unique-prompts",
                    "--duration",
                    "600",
                ],
            )
        else:
            raise ValueError(f"unsupported trigger {trigger!r}")

    async def capture(self, started_at) -> None:
        alert = await asyncio.to_thread(
            c.wait_for_alert, self.alertname, 180.0, 4.0
        )
        # Alertmanager groups alerts by alertname/namespace/pod and uses
        # group_interval=1m, so a second fault of the same alert class (e.g.
        # http5xx-01 then http5xx-02) can take up to a minute to produce a new
        # webhook delivery. Wait longer than the group interval.
        original_events = await fetch_raw_events(
            self.alertname,
            started_at,
            label_filters=self.label_filters,
            expect=1,
            timeout=90.0,
        )
        if not original_events:
            raise TimeoutError(
                f"alert {self.alertname} fired but no raw event reached Kafka"
            )
        original = original_events[0]
        fingerprint = original["fingerprint"]
        codes = await asyncio.to_thread(send_duplicate_notifications, original)
        existing_ids = {event["event_id"] for event in original_events}
        all_events = list(original_events)
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline and len(all_events) < 1 + REPEATS:
            more = await fetch_raw_events(
                self.alertname,
                started_at,
                fingerprint=fingerprint,
                label_filters=self.label_filters,
                exclude_event_ids={event["event_id"] for event in all_events},
                expect=1 + REPEATS - len(all_events),
                timeout=5.0,
            )
            for event in more:
                if event["event_id"] not in {e["event_id"] for e in all_events}:
                    all_events.append(event)
        all_events.sort(key=lambda event: event.get("occurred_at", ""))
        self.captured = {
            "scenario_id": self.scenario["id"],
            "alertname": self.alertname,
            "fingerprint": fingerprint,
            "alert": {k: alert.get(k) for k in ("labels", "annotations", "state", "value", "activeAt")},
            "duplicate_webhook_statuses": list(codes),
            "event_ids": [event["event_id"] for event in all_events],
            "raw_events": all_events,
            "captured_at": c.iso(c.now_utc()),
        }
        self.data_dir.mkdir(parents=True, exist_ok=True)
        c.write_json(self.data_dir / "raw_events.json", self.captured)

    async def cleanup(self) -> None:
        trigger = self.trigger_kind
        if trigger == "k8s_manifest":
            if self.scenario.get("manifest"):
                c.kubectl(
                    "delete", "-f", self.scenario["manifest"], "--ignore-not-found", "--wait=true"
                )
        elif trigger in {"fault_http_backend_timeout", "fault_http_retry_storm"}:
            stop_process(self.load_proc)
            self.load_proc = None
            c.http_json(
                f"{c.FAULT_HTTP_URL}/admin/mode?mode=ok", method="POST", payload={}
            )
            self.mode_changed = False
        elif trigger == "stop_aggregator_and_publish_events":
            c.compose("start", "aggregator", check=True)
            self.aggregator_stopped = False
        elif trigger == "burst_events_while_aggregator_alive":
            c.compose("up", "-d", "--force-recreate", "--no-deps", "aggregator", check=True)
            self.aggregator_throttled = False
        elif trigger in {"vllm_high_concurrency_load", "vllm_long_context_load"}:
            stop_process(self.load_proc)
            self.load_proc = None
        # Wait for the alert to resolve (OOM/crashloop/PVC/imagepull resolve when
        # the resource disappears; 5xx/TTFT need the rate window; lag needs the
        # consumer to catch up). Rate-based alerts must stay clear for a while:
        # a brief clear followed by a re-fire from the same 1m window suppresses
        # the next Alertmanager notification and leaves the next scenario with
        # no raw event (observed on ttft-02 in the first full rerun).
        stable = 0.0
        if trigger.startswith("fault_http_") or trigger.startswith("vllm_"):
            stable = 35.0
        elif trigger in {"burst_events_while_aggregator_alive", "stop_aggregator_and_publish_events"}:
            stable = 12.0
        try:
            c.wait_for_alert_clear(
                [self.alertname], timeout=240.0, interval=5.0, stable_seconds=stable
            )
        except TimeoutError as exc:
            print(f"WARNING cleanup alert still firing: {exc}", flush=True)
        if trigger == "stop_aggregator_and_publish_events":
            # Give the restarted aggregator a moment to drain; lag should drop to 0.
            for _ in range(30):
                try:
                    result = c.prom_query(
                        'sum(edap_consumer_lag{group="aggregator",topic="raw_events"})'
                    )
                    if result and float(result[0]["value"][1]) == 0:
                        break
                except Exception:
                    pass
                await asyncio.sleep(2)


async def capture_one(scenario: dict[str, Any], root: Path) -> dict[str, Any]:
    data_dir = root / scenario["id"]
    run = ScenarioRun(scenario, data_dir)
    started_at = c.now_utc() - timedelta(seconds=3)
    print(f"[{scenario['id']}] trigger={scenario['trigger']} alert={scenario['expected_alert']}", flush=True)
    error: str | None = None
    try:
        await run.trigger()
        await run.capture(started_at)
        if run.captured is None:
            raise RuntimeError("no capture produced")
        events = run.captured["raw_events"]
        print(
            f"[{scenario['id']}] captured {len(events)} raw event(s); "
            f"statuses={run.captured['duplicate_webhook_statuses']}",
            flush=True,
        )
    except Exception as exc:  # noqa: BLE001 - record and continue with cleanup
        import traceback

        error = f"{type(exc).__name__}: {exc}"
        print(f"[{scenario['id']}] ERROR {error}", flush=True)
        traceback.print_exc()
    finally:
        try:
            await run.cleanup()
        except Exception as exc:  # noqa: BLE001
            print(f"[{scenario['id']}] CLEANUP ERROR {type(exc).__name__}: {exc}", flush=True)
    if error:
        c.write_json(data_dir / "error.json", {"scenario_id": scenario["id"], "error": error})
    return {"scenario_id": scenario["id"], "ok": error is None, "error": error}


async def main() -> None:
    parser = argparse.ArgumentParser(description="Capture real fault raw events for evaluation")
    parser.add_argument("--only", nargs="*", default=None)
    parser.add_argument("--skip", nargs="*", default=None)
    parser.add_argument(
        "--data-dir",
        default=str(c.DATA_DIR / "capture"),
        help="where to write per-scenario raw events",
    )
    args = parser.parse_args()
    c.load_env()
    scenarios = c.load_scenarios()["scenarios"]
    selected = [
        scenario
        for scenario in scenarios
        if (args.only is None or scenario["id"] in args.only)
        and scenario["id"] not in (args.skip or [])
    ]
    root = Path(args.data_dir)
    root.mkdir(parents=True, exist_ok=True)
    # Clean slate: remove old fault namespace, ensure fault-http is back to ok.
    print("resetting faults namespace and fault-http mode", flush=True)
    c.kubectl("delete", "namespace", "faults", "--ignore-not-found", "--wait=true")
    c.kubectl("apply", "-f", "faults/namespace.yaml", check=True)
    try:
        c.http_json(f"{c.FAULT_HTTP_URL}/admin/mode?mode=ok", method="POST", payload={})
    except Exception as exc:  # noqa: BLE001
        print(f"warning: could not reset fault-http: {exc}", flush=True)
    # Ensure the aggregator is running normally.
    c.compose("up", "-d", "--force-recreate", "--no-deps", "aggregator", check=True)
    await asyncio.sleep(3)
    results = []
    for scenario in selected:
        results.append(await capture_one(scenario, root))
        await asyncio.sleep(3)
    manifest = {
        "captured_at": c.iso(c.now_utc()),
        "rounds_captured": 1,
        "repeats_per_scenario": REPEATS,
        "results": results,
    }
    c.write_json(root / "capture_summary.json", manifest)
    print(json.dumps(manifest, indent=2), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
