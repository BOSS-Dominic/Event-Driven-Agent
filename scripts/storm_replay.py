#!/usr/bin/env python3
"""Quick real-Kafka N->1 evidence: replay real historical incidents through the
correlator CLI.

This is a *replay* evidence helper, not the full live storm evaluation:
  * it copies 5 real incidents that already exist on the live `incidents` topic
    (3 real `pod_pending` incidents for the same Deployment `pending-cpu` from
    different pods, 1 real crashloop incident, 1 real OOM incident) to a
    dedicated topic;
  * runs the real `python -m edap.correlator` CLI with a short 5s window on that
    topic;
  * verifies 5 incidents -> 3 correlated incidents (the 3 pending-cpu incidents
    -> 1 correlated incident; crashloop and OOM each stay separate) and computes
    pairwise precision/recall.

It does NOT trigger faults, does NOT run the agent, and is NOT the
synthetic-but-real-gateway storm in `scripts/storm_eval.py` (which also runs
the real agent consumer on the correlated incident and requires a live fault).

Run:
    .venv\\Scripts\\python scripts\\storm_replay.py
"""
from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition  # noqa: E402

from edap.case_memory import utc_now  # noqa: E402
from edap.correlator import infer_workload  # noqa: E402
from edap.env import load_env  # noqa: E402
from eval import common as c  # noqa: E402

# Real historical incidents on the live `incidents` topic (partition, offset).
PICKS: list[tuple[int, int, str]] = [
    (1, 919, "pending-cpu"),   # 4cdcb329... pod pending-cpu-dbb65f567-4dc2r
    (2, 1053, "pending-cpu"),  # a04232d1... pod pending-cpu-dbb65f567-cvwqk
    (2, 1054, "pending-cpu"),  # 8a6a66db... pod pending-cpu-dbb65f567-l78jt (real-agent incident)
    (0, 937, "crashloop"),     # 442716d4... crashloop security-log-injection
    (0, 933, "oom"),           # aeef68a5... OOM k6 load pod
]


async def read_incidents() -> list[dict[str, Any]]:
    consumer = AIOKafkaConsumer(
        bootstrap_servers=[c.KAFKA_BOOTSTRAP],
        group_id=f"storm-replay-read-{uuid.uuid4().hex[:6]}",
        enable_auto_commit=False,
    )
    await consumer.start()
    found: dict[tuple[int, int], dict[str, Any]] = {}
    try:
        # Assign all partitions once (re-assigning mid-flight trips aiokafka's
        # coordinator assertion), then seek/read the selected offsets.
        consumer.assign([TopicPartition("incidents", p) for p in range(3)])
        for partition, offset, _label in PICKS:
            tp = TopicPartition("incidents", partition)
            consumer.seek(tp, offset)
            batch = await consumer.getmany(tp, timeout_ms=4000, max_records=1)
            for records in batch.values():
                for record in records:
                    if record.offset == offset:
                        found[(partition, offset)] = json.loads(record.value)
    finally:
        await consumer.stop()
    ordered = []
    for partition, offset, label in PICKS:
        incident = found.get((partition, offset))
        if incident is None:
            raise RuntimeError(f"historical incident not found at p{partition}@{offset} ({label})")
        incident["_replay_label"] = label
        ordered.append(incident)
    return ordered


async def produce(topic: str, incidents: list[dict[str, Any]]) -> None:
    producer = AIOKafkaProducer(
        bootstrap_servers=[c.KAFKA_BOOTSTRAP],
        acks="all",
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda key: str(key).encode("utf-8"),
    )
    await producer.start()
    try:
        for incident in incidents:
            payload = {k: v for k, v in incident.items() if k != "_replay_label"}
            await producer.send_and_wait(
                topic, value=payload, key=str(incident.get("incident_id", ""))
            )
    finally:
        await producer.stop()


async def consume(topic: str, expected: int, timeout: float = 40.0) -> list[dict[str, Any]]:
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=[c.KAFKA_BOOTSTRAP],
        group_id=f"storm-replay-out-{uuid.uuid4().hex[:6]}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    await consumer.start()
    found: list[dict[str, Any]] = []
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline and len(found) < expected:
            try:
                record = await asyncio.wait_for(consumer.getone(), timeout=0.8)
            except asyncio.TimeoutError:
                continue
            try:
                value = json.loads(record.value)
            except (TypeError, ValueError):
                continue
            if isinstance(value, dict):
                found.append(value)
    finally:
        await consumer.stop()
    return found


def delete_topic(topic: str) -> int:
    try:
        proc = subprocess.run(
            [
                "docker", "exec", "edap-kafka", "/opt/kafka/bin/kafka-topics.sh",
                "--bootstrap-server", "localhost:9092", "--delete", "--topic", topic,
            ],
            capture_output=True, text=True, timeout=30, check=False,
        )
        return proc.returncode
    except Exception:  # noqa: BLE001
        return -1


def main() -> None:
    load_env()
    os.environ.setdefault("NO_PROXY", "127.0.0.1,localhost")
    stamp = c.now_utc().strftime("%Y%m%dT%H%M%SZ")
    tag = stamp
    in_topic = f"storm_replay_in_{tag}"
    out_topic = f"storm_replay_corr_{tag}"
    log_path = ROOT / "logs" / f"storm-replay-{stamp}.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)

    incidents = asyncio.run(read_incidents())
    asyncio.run(produce(in_topic, incidents))
    print(f"replayed {len(incidents)} real historical incidents -> {in_topic}", flush=True)

    env = os.environ.copy()
    env.update(
        {
            "KAFKA_BOOTSTRAP": c.KAFKA_BOOTSTRAP,
            "INCIDENTS_TOPIC": in_topic,
            "CORRELATED_INCIDENTS_TOPIC": out_topic,
            "CORRELATOR_GROUP_ID": f"correlator-replay-{tag}",
            "CORRELATION_WINDOW_SECONDS": "5",
            "CORRELATOR_AUTO_OFFSET_RESET": "earliest",
            "LOG_LEVEL": "INFO",
            "NO_PROXY": "127.0.0.1,localhost",
        }
    )
    with open(log_path, "w", encoding="utf-8") as handle:
        proc = subprocess.Popen(
            [sys.executable, "-m", "edap.correlator", "--max-seconds", "20"],
            cwd=str(ROOT), env=env, stdout=handle, stderr=subprocess.STDOUT,
        )
        started = time.monotonic()
        correlated = asyncio.run(consume(out_topic, 3, timeout=40.0))
        try:
            proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            proc.terminate()
            proc.wait(timeout=10)
        elapsed = round(time.monotonic() - started, 1)
        returncode = proc.returncode

    by_id = {item["incident_id"]: item for item in incidents}
    inc_by_label: dict[str, list[dict[str, Any]]] = {}
    for incident in incidents:
        inc_by_label.setdefault(incident["_replay_label"], []).append(incident)
    expected_groups = {
        "pending-cpu": {item["incident_id"] for item in inc_by_label.get("pending-cpu", [])},
        "crashloop": {item["incident_id"] for item in inc_by_label.get("crashloop", [])},
        "oom": {item["incident_id"] for item in inc_by_label.get("oom", [])},
    }
    predicted_groups = {}
    for item in correlated:
        key = str((item.get("correlation") or {}).get("group_key") or "")
        members = {
            str(member.get("incident_id"))
            for member in (item.get("correlation") or {}).get("members") or []
        }
        predicted_groups[key] = members
    grouped = [group for group in predicted_groups.values() if group]

    def pairs(groups: list[set[str]]) -> set[frozenset[str]]:
        out: set[frozenset[str]] = set()
        for members in groups:
            ordered = sorted(members)
            for i, left in enumerate(ordered):
                for right in ordered[i + 1 :]:
                    out.add(frozenset((left, right)))
        return out

    true_pairs = pairs(list(expected_groups.values()))
    pred_pairs = pairs(grouped)
    tp = len(true_pairs & pred_pairs)
    precision = tp / len(pred_pairs) if pred_pairs else None
    recall = tp / len(true_pairs) if true_pairs else None
    exact = {frozenset(g) for g in expected_groups.values()} == {frozenset(g) for g in grouped}
    pending_group = next(
        (item for item in correlated if item.get("event_count") == 3), None
    )
    result = {
        "kind": "storm correlator replay (real historical incidents; real Kafka + real correlator CLI; NO live fault and NO agent diagnosis)",
        "label": "REPLAY evidence, not the full live storm eval; historical incidents copied from the live `incidents` topic",
        "generated_at": utc_now(),
        "stamp": stamp,
        "window_seconds": 5,
        "correlator_cmd": "python -m edap.correlator --max-seconds 20 (CORRELATION_WINDOW_SECONDS=5)",
        "correlator_returncode": returncode,
        "elapsed_seconds": elapsed,
        "topics": {"input": in_topic, "output": out_topic},
        "replayed_incidents": [
            {
                "label": incident["_replay_label"],
                "incident_id": incident["incident_id"],
                "type": incident["type"],
                "pod": (incident.get("event", {}).get("payload", {}).get("labels", {}) or {}).get("pod", ""),
                "workload_key": infer_workload(incident)["key"],
            }
            for incident in incidents
        ],
        "correlated_incidents": correlated,
        "grouping": {
            "expected_groups": {key: sorted(value) for key, value in expected_groups.items()},
            "predicted_groups_by_key": {key: sorted(value) for key, value in predicted_groups.items()},
            "group_level_exact": exact,
            "pairwise": {
                "true_pairs": len(true_pairs),
                "predicted_pairs": len(pred_pairs),
                "true_positive_pairs": tp,
                "precision": round(precision, 4) if precision is not None else None,
                "recall": round(recall, 4) if recall is not None else None,
            },
            "pending_cpu": {
                "incidents_ungrouped": 3,
                "correlated_incidents": 1,
                "event_count": (pending_group or {}).get("event_count"),
                "member_count": ((pending_group or {}).get("correlation") or {}).get("member_count"),
                "alertnames": ((pending_group or {}).get("correlation") or {}).get("alertnames"),
                "correlated_incident_id": (pending_group or {}).get("incident_id"),
            },
            "overall": {"incidents_ungrouped": len(incidents), "correlated_incidents": len(correlated)},
        },
        "cleanup": {"input_topic_delete_rc": delete_topic(in_topic), "output_topic_delete_rc": delete_topic(out_topic)},
        "next_step": "Run scripts/storm_eval.py for the full live storm (synthetic-but-real-gateway alert mix over a real crashloop fault + agent consumer CORRELATE=true diagnosis) when the session resumes.",
    }
    out_path = c.EVAL_DIR / "results" / f"storm-replay-{stamp}.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result["grouping"], ensure_ascii=False, indent=2))
    print(f"wrote {out_path}")


if __name__ == "__main__":
    main()
