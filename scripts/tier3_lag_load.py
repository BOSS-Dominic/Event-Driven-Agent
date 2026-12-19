#!/usr/bin/env python3
"""Produce synthetic, schema-valid raw_events for the Tier 3 KEDA/alert drills.

Every event uses the same `fingerprint` (default ``tier3-lag-drill``) and a
unique ``event_id``. The aggregator therefore processes each event (Redis
`processed:<event_id>` is new) but emits at most ONE incident per 5-minute
window for that fingerprint, so a 600-event burst does not create 600 incidents
or 600 LLM calls. Keys are cycled over three values so the load is spread over
the three raw_events partitions.

It talks to the Compose broker through the kafka container's own CLI, i.e. the
same path the host uses (`kafka:9092` inside the Compose network), so it never
depends on the kind listener.

Usage (from the repo root):
    python scripts/tier3_lag_load.py --count 600
    python scripts/tier3_lag_load.py --count 600 --dry-run   # write JSONL only

Requires: Docker Desktop + the Compose `kafka` container running (name
`edap-kafka`). Standard library only, so any Python 3.8+ works.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUT = REPO_ROOT / "logs" / "tier3" / "lag-events.jsonl"


def build_events(count: int, fingerprint: str, keys: int, topic_type: str, severity: str) -> list[str]:
    lines: list[str] = []
    for i in range(count):
        now = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        event = {
            "schema_version": "1.0",
            "event_id": str(uuid.uuid4()),
            "source": "tier3_lag_drill",
            "type": topic_type,
            "severity": severity,
            "fingerprint": fingerprint,
            "occurred_at": now,
            "payload": {
                "drill": "tier3-keda-lag",
                "index": i,
                "note": "synthetic raw_events load for KEDA scaling and Kafka alert drills",
            },
        }
        key = f"{fingerprint}-{(i % max(keys, 1))}"
        lines.append(f"{key}:{json.dumps(event, separators=(',', ':'))}")
    return lines


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--count", type=int, default=600, help="number of events to produce")
    parser.add_argument("--fingerprint", default="tier3-lag-drill")
    parser.add_argument("--keys", type=int, default=3, help="number of distinct keys to cycle (spread over partitions)")
    parser.add_argument("--type", dest="topic_type", default="consumer_lag")
    parser.add_argument("--severity", default="warning")
    parser.add_argument("--container", default="edap-kafka", help="Compose Kafka container name")
    parser.add_argument("--topic", default="raw_events")
    parser.add_argument("--out", default=str(DEFAULT_OUT), help="JSONL file to write (and pipe to the producer)")
    parser.add_argument("--dry-run", action="store_true", help="write the JSONL file but do not produce")
    args = parser.parse_args(argv)

    if args.count < 1:
        print("error: --count must be >= 1", file=sys.stderr)
        return 2

    lines = build_events(args.count, args.fingerprint, args.keys, args.topic_type, args.severity)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"wrote {len(lines)} events to {out}")
    if args.dry_run:
        print("dry-run: first line:", lines[0][:200] + "...")
        return 0

    cmd = [
        "docker", "exec", "-i", args.container,
        "/opt/kafka/bin/kafka-console-producer.sh",
        "--bootstrap-server", "kafka:9092",
        "--topic", args.topic,
        "--property", "parse.key=true",
        "--property", "key.separator=:",
    ]
    started = time.time()
    proc = subprocess.run(cmd, input=("\n".join(lines) + "\n").encode("utf-8"))
    elapsed = time.time() - started
    if proc.returncode != 0:
        print(f"error: kafka-console-producer exited {proc.returncode}", file=sys.stderr)
        return proc.returncode
    print(f"produced {len(lines)} events to {args.topic} in {elapsed:.1f}s (fingerprint={args.fingerprint})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
