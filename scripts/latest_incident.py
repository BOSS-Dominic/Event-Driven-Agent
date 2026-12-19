#!/usr/bin/env python3
"""Fetch the latest incident message from Kafka (for the demo / manual checks).

Reads the last record of each partition of the `incidents` topic (or --topic)
without joining a consumer group, picks the newest by `created_at` (falling back
to window start), prints it and optionally writes it to a file.

Example:
    .venv\\Scripts\\python scripts\\latest_incident.py --output logs\\demo-incident.json
"""
from __future__ import annotations

import argparse
import asyncio
import json
import time
import uuid
from pathlib import Path

from aiokafka import AIOKafkaConsumer, TopicPartition


async def main() -> None:
    parser = argparse.ArgumentParser(description="Read the latest incident from Kafka")
    parser.add_argument("--bootstrap", default="localhost:29092")
    parser.add_argument("--topic", default="incidents")
    parser.add_argument("--output", default="")
    parser.add_argument("--type", default="", help="only incidents of this type, e.g. pod_pending")
    parser.add_argument("--pod-prefix", default="", help="only incidents whose event pod starts with this")
    parser.add_argument("--tail", type=int, default=25, help="records to inspect per partition")
    args = parser.parse_args()

    consumer = AIOKafkaConsumer(
        bootstrap_servers=[args.bootstrap],
        group_id=f"edap-latest-{uuid.uuid4().hex[:8]}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    await consumer.start()
    try:
        consumer.subscribe([args.topic])
        deadline = time.monotonic() + 12.0
        tps: set[TopicPartition] = set()
        while time.monotonic() < deadline and not tps:
            tps = set(consumer.assignment())
            if not tps:
                await asyncio.sleep(0.25)
        if not tps:
            raise SystemExit(f"topic {args.topic!r} not found or no partition assignment")
        ends = await consumer.end_offsets(list(tps))
        selected = []
        for tp in tps:
            end = ends.get(tp, 0)
            if end and end > 0:
                consumer.seek(tp, max(0, end - max(1, args.tail)))
                selected.append(tp)
        if not selected:
            raise SystemExit(f"topic {args.topic!r} has no records")
        messages = []
        for tp in selected:
            batch = await consumer.getmany(tp, timeout_ms=3000, max_records=max(1, args.tail))
            for records in batch.values():
                for record in records:
                    try:
                        value = json.loads(record.value)
                    except Exception:
                        continue
                    messages.append((record.timestamp or 0, value))
        if not messages:
            raise SystemExit("no readable JSON records at the tail of the topic")
        if args.type:
            messages = [(ts, v) for ts, v in messages if v.get("type") == args.type]
        if args.pod_prefix:
            def pod_of(value: dict) -> str:
                return str(
                    value.get("event", {}).get("payload", {}).get("labels", {}).get("pod", "")
                )
            messages = [(ts, v) for ts, v in messages if pod_of(v).startswith(args.pod_prefix)]
        if not messages:
            raise SystemExit("no incident matched the requested filters in the tail")
        messages.sort(key=lambda item: item[0], reverse=True)
        incident = messages[0][1]
        text = json.dumps(incident, ensure_ascii=False, indent=2)
        print(text)
        if args.output:
            out = Path(args.output)
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(text + "\n", encoding="utf-8")
            print(f"\nwrote {out}")
    finally:
        await consumer.stop()


if __name__ == "__main__":
    asyncio.run(main())
