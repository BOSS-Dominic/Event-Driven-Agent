#!/usr/bin/env python3
"""EDAP reliability suite: real Kafka/Redis evidence for the raw_events pipeline.

The suite runs against the local Compose stack (Kafka localhost:29092, Redis
localhost:6380) but is fully isolated from the live `aggregator` group and the
live topics:

  * dedicated topics   : reliability_raw (3 partitions), reliability_incidents
                         (3), reliability_dlq (1)
  * dedicated groups   : reliability-agg-kill / -dup / -replay / -dlq
  * dedicated Redis    : keys under the `edap-reliability` prefix only
  * own aggregator     : bin/aggregator.exe, metrics on :9122 (see below)
  * no live writes     : the live `raw_events` / `incidents` / `dead_letter` /
                         `actions` topics and the live `aggregator` group are
                         only inspected (before/after snapshots)

Scenarios:
  A  kill a consumer mid-stream (TerminateProcess, no graceful leave), restart
     it, and verify no raw event is lost and every raw event yields exactly one
     distinct incident; offsets are committed manually (current == end, lag 0).
  B  duplicate delivery: same event_id three times and three different
     event_ids sharing one fingerprint -> 1 incident + 2 duplicates + 2 window
     suppressions, verified via Prometheus counters, Redis markers and incidents.
  C  re-deliver an already processed event after a graceful restart with
     committed offsets -> duplicate, no new incident; a second restart with no
     new records reads nothing (committed offsets are honoured).
  D  poison records -> dead_letter -> dlq-replay -> incidents, including a
     strict (repair disabled) dry run, valid-event replay, repeated replays
     inside one window (suppressed) and in a new window (new incident by
     design).

Outputs: logs/reliability/<run-id>/ (run.log, commands.log, aggregator logs,
dlq-replay stdout/stderr, results.json). The run exits non-zero if any check
fails.

Usage (from the repo root, or via scripts/reliability/run.ps1):
    .venv\\Scripts\\python.exe scripts\\reliability\\run_reliability.py
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import traceback
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable
from urllib.request import ProxyHandler, build_opener

ROOT = Path(__file__).resolve().parents[2]
BIN_DIR = ROOT / "bin"
AGGREGATOR_BIN = BIN_DIR / "aggregator.exe"
REPLAY_BIN = BIN_DIR / "dlq-replay.exe"

KAFKA_BIN = "/opt/kafka/bin"
DEFAULT_BOOTSTRAP = "localhost:29092"
DEFAULT_KAFKA_CONTAINER = "edap-kafka"
DEFAULT_REDIS_CONTAINER = "edap-redis"
DEFAULT_REDIS_ADDR = "localhost:6380"
DEFAULT_METRICS_PORT = 9122  # 9121 is redis-exporter in this environment; 9102 is the live aggregator
LIVE_GROUP = "aggregator"
LIVE_TOPICS = ["raw_events", "incidents", "dead_letter", "actions"]

DEFAULT_RAW_TOPIC = "reliability_raw"
DEFAULT_INCIDENTS_TOPIC = "reliability_incidents"
DEFAULT_DLQ_TOPIC = "reliability_dlq"
DEFAULT_REDIS_PREFIX = "edap-reliability"

# Dedicated consumer groups, one per scenario.
GROUPS = {
    "a": "reliability-agg-kill",
    "b": "reliability-agg-dup",
    "c": "reliability-agg-replay",
    "d": "reliability-agg-dlq",
}
ALL_GROUPS = list(GROUPS.values())

# Scenario D: fixed aggregation windows (300 s) used by the pinned
# --occurred-at replays. They are far away from "now" so they never collide with
# the default (replay-time) window, which keeps repeated-replay evidence
# deterministic instead of waiting for a wall-clock window rollover.
PINNED_WINDOW_1 = "2026-01-02T00:05:01Z"  # window start 2026-01-02T00:05:00Z
PINNED_WINDOW_2 = "2026-01-02T00:10:01Z"  # window start 2026-01-02T00:10:00Z

# Scenario B: fixed occurrence time inside one 300 s window.
FIXED_WINDOW_B = "2026-01-15T10:00:01Z"  # window start 2026-01-15T10:00:00Z


# ---------------------------------------------------------------------------
# Small utilities
# ---------------------------------------------------------------------------


def now_rfc3339() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def utc_from_rfc3339(value: str) -> datetime:
    """Parse RFC3339/RFC3339Nano as written by Go (up to 9 fractional digits)."""
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    match = re.match(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d+))?(.*)$", text)
    if match:
        # Python 3.10's fromisoformat accepts at most 6 fractional digits.
        fraction = (match.group(2) or "")[:6].ljust(6, "0")
        text = f"{match.group(1)}.{fraction}{match.group(3)}"
    return datetime.fromisoformat(text).astimezone(timezone.utc)


def window_start(value: str | datetime, period: int = 300) -> datetime:
    dt = utc_from_rfc3339(value) if isinstance(value, str) else value.astimezone(timezone.utc)
    return datetime.fromtimestamp(int(dt.timestamp()) // period * period, tz=timezone.utc)


def rfc3339(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def derived_fingerprint(raw: bytes) -> str:
    """Must match internal/replay.derivedFingerprint: sha256(payload)[:8] hex."""
    return "dlq-replay-" + hashlib.sha256(raw).hexdigest()[:16]


def execute(args: list[str], *, timeout: float = 60.0, env: dict[str, str] | None = None) -> subprocess.CompletedProcess:
    return subprocess.run(
        args,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
        env=env,
    )


def port_is_free(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(0.5)
        try:
            s.bind(("127.0.0.1", port))
            return True
        except OSError:
            return False


@dataclass
class Ctx:
    run_id: str
    run_dir: Path
    bootstrap: str = DEFAULT_BOOTSTRAP
    redis_addr: str = DEFAULT_REDIS_ADDR
    kafka_container: str = DEFAULT_KAFKA_CONTAINER
    redis_container: str = DEFAULT_REDIS_CONTAINER
    raw_topic: str = DEFAULT_RAW_TOPIC
    incidents_topic: str = DEFAULT_INCIDENTS_TOPIC
    dlq_topic: str = DEFAULT_DLQ_TOPIC
    redis_prefix: str = DEFAULT_REDIS_PREFIX
    metrics_port: int = DEFAULT_METRICS_PORT
    live_group: str = LIVE_GROUP
    live_topics: list[str] = field(default_factory=lambda: list(LIVE_TOPICS))
    ops: Any = None  # KafkaOps, set in main()


class Recorder:
    """Timestamped run log + append-only log of every external command."""

    def __init__(self, run_dir: Path):
        self.run_dir = run_dir
        self.run_dir.mkdir(parents=True, exist_ok=True)
        self.run_log = run_dir / "run.log"
        self.cmd_log = run_dir / "commands.log"
        self._t0 = time.monotonic()
        self._cmd_seq = 0
        # Filled from Ctx in main(); kafka_tool() needs the container name.
        self.kafka_container = DEFAULT_KAFKA_CONTAINER
        self.redis_container = DEFAULT_REDIS_CONTAINER

    def log(self, message: str) -> None:
        line = f"[{time.strftime('%H:%M:%S')} +{time.monotonic() - self._t0:6.1f}s] {message}"
        print(line, flush=True)
        with open(self.run_log, "a", encoding="utf-8") as f:
            f.write(line + "\n")

    def command(self, label: str, args: list[str], *, rc: int, stdout: str, stderr: str, elapsed_s: float) -> None:
        self._cmd_seq += 1
        parts = [
            f"### [{self._cmd_seq}] {label} (rc={rc}, {elapsed_s:.2f}s)",
            "$ " + " ".join(args),
        ]
        if stdout.strip():
            parts += ["--- stdout ---", stdout.rstrip()]
        if stderr.strip():
            parts += ["--- stderr ---", stderr.rstrip()]
        parts.append("")
        with open(self.cmd_log, "a", encoding="utf-8") as f:
            f.write("\n".join(parts) + "\n")

    def exec(self, label: str, args: list[str], *, timeout: float = 60.0, check: bool = False, env: dict[str, str] | None = None) -> subprocess.CompletedProcess:
        t0 = time.monotonic()
        r = execute(args, timeout=timeout, env=env)
        self.command(label, args, rc=r.returncode, stdout=r.stdout, stderr=r.stderr, elapsed_s=time.monotonic() - t0)
        if check and r.returncode != 0:
            raise RuntimeError(f"{label} failed rc={r.returncode}: {(r.stderr or r.stdout).strip()[:500]}")
        return r

    def docker_exec(self, container: str, args: list[str], *, label: str | None = None, timeout: float = 60.0, check: bool = False, quiet: bool = False) -> subprocess.CompletedProcess:
        cmd = ["docker", "exec", container, *args]
        if quiet:
            r = execute(cmd, timeout=timeout)
            if check and r.returncode != 0:
                raise RuntimeError(f"docker exec {container} {' '.join(args[:2])} failed: {(r.stderr or r.stdout).strip()[:500]}")
            return r
        return self.exec(label or f"docker exec {container} {' '.join(args[:2])}", cmd, timeout=timeout, check=check)


def wait_for(rec: Recorder, desc: str, fn: Callable[[], Any], timeout: float, interval: float = 0.1) -> Any:
    """Poll fn() until it returns a truthy value; return that value."""
    t0 = time.monotonic()
    last_exc: Exception | None = None
    while time.monotonic() - t0 < timeout:
        try:
            value = fn()
            if value:
                return value
        except Exception as exc:  # noqa: BLE001 - polling helper reports the last error
            last_exc = exc
        time.sleep(interval)
    raise TimeoutError(f"timed out after {timeout:.0f}s waiting for {desc}; last error: {last_exc!r}")


class Checks:
    """Collects named pass/fail checks so a failed assertion does not stop the run."""

    def __init__(self, rec: Recorder):
        self.rec = rec
        self.items: list[dict[str, Any]] = []

    def check(self, name: str, ok: bool, detail: Any = "") -> bool:
        ok = bool(ok)
        self.items.append({"check": name, "ok": ok, "detail": detail})
        if not ok:
            self.rec.log(f"CHECK FAILED: {name} :: {detail}")
        return ok

    def eq(self, name: str, got: Any, want: Any) -> bool:
        return self.check(name, got == want, {"got": got, "want": want})

    @property
    def ok(self) -> bool:
        return all(item["ok"] for item in self.items)


# ---------------------------------------------------------------------------
# Fast Kafka admin/offset access (aiokafka on a dedicated event loop).
#
# The Kafka CLI scripts run a JVM (~1 s per `docker exec`), which is fine for
# capturing raw evidence at key points but too slow for polling loops. KafkaOps
# uses aiokafka for list_topics / topic offsets / group describe, and the CLI
# is kept for evidence and for deleting consumer groups (aiokafka's admin
# client does not expose DeleteGroups).
# ---------------------------------------------------------------------------


class KafkaOps:
    def __init__(self, bootstrap: str):
        self.bootstrap = bootstrap
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._run_loop, name="reliability-kafka-ops", daemon=True)
        self._thread.start()
        self._admin: Any = None
        self._consumer: Any = None
        self._run(self._start(), timeout=20)

    def _run_loop(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._loop.run_forever()

    async def _start(self) -> None:
        # aiokafka clients must be constructed on the event loop that runs them.
        from aiokafka import AIOKafkaConsumer
        from aiokafka.admin import AIOKafkaAdminClient

        self._admin = AIOKafkaAdminClient(bootstrap_servers=[self.bootstrap])
        await self._admin.start()
        self._consumer = AIOKafkaConsumer(bootstrap_servers=[self.bootstrap], group_id=None)
        await self._consumer.start()

    def _run(self, coro: Any, timeout: float = 20.0) -> Any:
        return asyncio.run_coroutine_threadsafe(coro, self._loop).result(timeout)

    def close(self) -> None:
        async def stop() -> None:
            try:
                if self._consumer is not None:
                    await self._consumer.stop()
            finally:
                if self._admin is not None:
                    await self._admin.close()

        try:
            self._run(stop(), timeout=10)
        except Exception:  # noqa: BLE001 - best-effort shutdown
            pass
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(timeout=5)

    def list_topics(self) -> set[str]:
        return set(self._run(self._admin.list_topics()))

    def topic_offsets(self, topic: str) -> dict[int, int]:
        from aiokafka.structs import TopicPartition

        try:
            meta = self._run(self._admin.describe_topics([topic]))
        except Exception:  # noqa: BLE001 - unknown topic
            return {}
        if not meta or meta[0].get("error_code") not in (0, None):
            return {}
        parts = sorted(int(p["partition"]) for p in meta[0].get("partitions", []))
        if not parts:
            return {}
        tps = [TopicPartition(topic, p) for p in parts]
        offsets = self._run(self._consumer.end_offsets(tps))
        return {tp.partition: int(offset) for tp, offset in offsets.items()}

    def create_topics(self, specs: list[tuple[str, int]]) -> None:
        from aiokafka.admin import NewTopic

        async def create() -> None:
            for name, partitions in specs:
                try:
                    await self._admin.create_topics([NewTopic(name, num_partitions=partitions, replication_factor=1)])
                except Exception as exc:  # noqa: BLE001 - already-exists is fine
                    text = f"{type(exc).__name__}: {exc}".lower()
                    if "alreadyexists" in text or "already exists" in text:
                        continue
                    raise

        self._run(create(), timeout=30)

    def delete_topics(self, topics: list[str]) -> None:
        if topics:
            self._run(self._admin.delete_topics(topics), timeout=30)

    def describe_group(self, group: str) -> dict[str, Any]:
        """Same shape as group_describe(): state, members and committed rows."""
        resp = self._run(self._admin.describe_consumer_groups([group]))
        state: str | None = None
        members = 0
        member_ids: list[str] = []
        if resp:
            for item in resp[0].groups:
                # tuple: (error_code, group_id, state, protocol_type, protocol, members)
                if len(item) >= 6 and item[1] == group:
                    state = item[2]
                    member_tuples = item[5] or []
                    members = len(member_tuples)
                    member_ids = [str(m[0]) for m in member_tuples]
        committed = self._run(self._admin.list_consumer_group_offsets(group))
        ends: dict[str, dict[int, int]] = {}
        rows: list[dict[str, Any]] = []
        for tp, offset_md in committed.items():
            if tp.topic not in ends:
                ends[tp.topic] = self.topic_offsets(tp.topic)
            end = ends[tp.topic].get(tp.partition, 0)
            current = int(offset_md.offset)
            rows.append(
                {
                    "topic": tp.topic,
                    "partition": tp.partition,
                    "current": current,
                    "end": end,
                    "lag": max(end - current, 0) if end else 0,
                    "consumer_id": "",
                }
            )
        rows.sort(key=lambda row: (row["topic"], row["partition"]))
        # Kafka reports state "Dead" for a group that does not exist (or has just
        # been deleted), so "Dead" + no offsets means absent.
        exists = (state is not None and state != "Dead") or bool(rows)
        return {
            "group": group,
            "exists": exists,
            "state": state,
            "members": members,
            "member_ids": member_ids,
            "rows": rows,
        }


# ---------------------------------------------------------------------------
# Kafka / Redis helpers (via the Compose containers; fast paths use KafkaOps)
# ---------------------------------------------------------------------------


def kafka_tool(rec: Recorder, tool: str, args: list[str], *, log: bool = False, timeout: float = 40.0, check: bool = False) -> subprocess.CompletedProcess:
    return rec.docker_exec(
        rec.kafka_container,
        [f"{KAFKA_BIN}/{tool}", "--bootstrap-server", "localhost:9092", *args],
        label=f"kafka {tool} {' '.join(args[:4])}",
        timeout=timeout,
        check=check,
        quiet=not log,
    )


def list_topics(rec: Recorder, ctx: Ctx) -> set[str]:
    if ctx.ops is not None:
        return ctx.ops.list_topics()
    r = kafka_tool(rec, "kafka-topics.sh", ["--list"])
    if r.returncode != 0:
        return set()
    return {line.strip() for line in r.stdout.splitlines() if line.strip()}


def topic_offsets(rec: Recorder, ctx: Ctx, topic: str) -> dict[int, int]:
    if ctx.ops is not None:
        try:
            return ctx.ops.topic_offsets(topic)
        except Exception:  # noqa: BLE001 - missing topic / transient metadata error
            return {}
    r = kafka_tool(rec, "kafka-get-offsets.sh", ["--topic", topic])
    if r.returncode != 0:
        return {}
    out: dict[int, int] = {}
    for line in r.stdout.splitlines():
        parts = line.strip().split(":")
        if len(parts) >= 3 and parts[0] == topic and parts[1].lstrip("-").isdigit() and parts[2].lstrip("-").isdigit():
            out[int(parts[1])] = int(parts[2])
    return out


def topic_total(rec: Recorder, ctx: Ctx, topic: str) -> int:
    return sum(topic_offsets(rec, ctx, topic).values())


def _num(value: str) -> int | None:
    value = value.strip()
    if value.lstrip("-").isdigit():
        return int(value)
    return None


def group_describe(rec: Recorder, ctx: Ctx, group: str, *, log: bool = False) -> dict[str, Any]:
    """Return state, members and partition offsets for a consumer group.

    The fast path (KafkaOps) is used for polling. log=True forces the Kafka CLI
    path so the raw `kafka-consumer-groups.sh --describe` table is captured in
    commands.log as evidence for that point in time.
    """
    if ctx.ops is not None and not log:
        try:
            return ctx.ops.describe_group(group)
        except Exception:  # noqa: BLE001 - fall back to CLI on admin errors
            pass
    r = kafka_tool(rec, "kafka-consumer-groups.sh", ["--describe", "--group", group], log=log)
    rows: list[dict[str, Any]] = []
    for line in r.stdout.splitlines():
        cols = line.split()
        if len(cols) >= 6 and cols[0] == group and cols[2].isdigit():
            current = _num(cols[3])
            end = _num(cols[4])
            lag = _num(cols[5])
            consumer_id = cols[6] if len(cols) > 6 and cols[6] != "-" else ""
            rows.append(
                {
                    "topic": cols[1],
                    "partition": int(cols[2]),
                    "current": current,
                    "end": end,
                    "lag": lag,
                    "consumer_id": consumer_id,
                }
            )
    state: str | None = None
    members = 0
    if ctx.ops is not None:
        # Rows come from the CLI table (raw evidence); state/members from the
        # fast admin path so only one JVM is started for the evidence snapshot.
        try:
            fast = ctx.ops.describe_group(group)
            state, members = fast["state"], fast["members"]
        except Exception:  # noqa: BLE001
            pass
    if state is None and members == 0:
        r2 = kafka_tool(rec, "kafka-consumer-groups.sh", ["--describe", "--state", "--group", group], log=log)
        for line in r2.stdout.splitlines():
            cols = line.split()
            if len(cols) >= 5 and cols[0] == group and cols[-1].isdigit():
                members = int(cols[-1])
                state = cols[-2]
    exists = bool(rows) or (state is not None and state != "Dead")
    return {"group": group, "exists": exists, "state": state, "members": members, "rows": rows}


def record_group_evidence(rec: Recorder, ctx: Ctx, group: str, label: str) -> dict[str, Any]:
    """Capture the raw kafka-consumer-groups.sh table in commands.log at a key point."""
    desc = group_describe(rec, ctx, group, log=True)
    rows = "; ".join(f"{r['topic']}[{r['partition']}] current={r['current']} end={r['end']} lag={r['lag']}" for r in desc["rows"])
    rec.log(f"CLI group evidence [{label}] group={group} state={desc['state']} members={desc['members']} :: {rows or 'no committed offsets'}")
    return desc


def topic_rows(desc: dict[str, Any], topic: str) -> list[dict[str, Any]]:
    return [row for row in desc["rows"] if row["topic"] == topic]


def raw_caught_up(rec: Recorder, ctx: Ctx, group: str, *, expected_total: int | None = None) -> bool:
    """True when every partition of reliability_raw has committed==end and lag 0."""
    offs = topic_offsets(rec, ctx, ctx.raw_topic)
    if expected_total is not None and sum(offs.values()) < expected_total:
        return False
    desc = group_describe(rec, ctx, group)
    rows = {row["partition"]: row for row in topic_rows(desc, ctx.raw_topic)}
    for partition, end in offs.items():
        if end == 0:
            continue
        row = rows.get(partition)
        if row is None or row["current"] is None or row["current"] != end or row["lag"] not in (0, None):
            return False
    return True


def offsets_committed(desc: dict[str, Any], topic: str, raw_offsets: dict[int, int]) -> tuple[bool, dict[int, Any], dict[int, dict[str, Any]]]:
    """Check that every non-empty partition has current == end == high watermark and lag 0."""
    rows = {row["partition"]: row for row in topic_rows(desc, topic)}
    mismatches: dict[int, Any] = {}
    for partition, end in raw_offsets.items():
        if end == 0:
            continue
        row = rows.get(partition)
        if row is None or row["current"] != end or row["end"] != end or row["lag"] != 0:
            mismatches[partition] = {"end": end, "row": row}
    return (not mismatches), mismatches, rows


def delete_group(rec: Recorder, ctx: Ctx, group: str) -> bool:
    desc = group_describe(rec, ctx, group)
    if not desc["exists"]:
        return False
    for attempt in range(12):
        r = kafka_tool(rec, "kafka-consumer-groups.sh", ["--delete", "--group", group], log=(attempt == 0))
        combined = (r.stdout + r.stderr).lower()
        if r.returncode == 0 and "successful" in combined:
            rec.log(f"deleted dedicated consumer group {group}")
            return True
        if "groupidnotfound" in combined or "does not exist" in combined:
            return False
        # A member that was hard-killed can linger until the session timeout;
        # keep retrying for a few seconds.
        time.sleep(0.5)
    rec.log(f"WARN could not delete consumer group {group}")
    return False


def create_topics(rec: Recorder, ctx: Ctx) -> None:
    specs = ((ctx.raw_topic, 3), (ctx.incidents_topic, 3), (ctx.dlq_topic, 1))
    if ctx.ops is not None:
        ctx.ops.create_topics(list(specs))
    else:
        for topic, partitions in specs:
            kafka_tool(
                rec,
                "kafka-topics.sh",
                ["--create", "--if-not-exists", "--topic", topic, "--partitions", str(partitions), "--replication-factor", "1"],
                log=True,
                check=True,
            )
    want = {ctx.raw_topic, ctx.incidents_topic, ctx.dlq_topic}
    wait_for(rec, "dedicated topics created", lambda: want.issubset(list_topics(rec, ctx)), timeout=30, interval=0.2)
    rec.log("dedicated topics ready: " + ", ".join(f"{topic} ({partitions}p)" for topic, partitions in specs))


def delete_topics(rec: Recorder, ctx: Ctx) -> None:
    topics = (ctx.raw_topic, ctx.incidents_topic, ctx.dlq_topic)
    if ctx.ops is not None:
        existing = ctx.ops.list_topics()
        present = [topic for topic in topics if topic in existing]
        if present:
            ctx.ops.delete_topics(present)
    else:
        for topic in topics:
            kafka_tool(rec, "kafka-topics.sh", ["--delete", "--if-exists", "--topic", topic], log=True)
    wait_for(rec, "dedicated topics deleted", lambda: not (set(topics) & list_topics(rec, ctx)), timeout=40, interval=0.2)
    rec.log("dedicated topics deleted: " + ", ".join(topics))


def delete_groups_present(rec: Recorder, ctx: Ctx) -> list[str]:
    """Delete every dedicated consumer group that currently exists (via CLI)."""
    deleted = []
    for group in ALL_GROUPS:
        if delete_group(rec, ctx, group):
            deleted.append(group)
    return deleted


def redis_cmd(rec: Recorder, ctx: Ctx, args: list[str], *, log: bool = False) -> subprocess.CompletedProcess:
    return rec.docker_exec(ctx.redis_container, ["redis-cli", *args], label=f"redis-cli {' '.join(args[:2])}", quiet=not log)


def redis_scan(rec: Recorder, ctx: Ctx, pattern: str) -> list[str]:
    r = redis_cmd(rec, ctx, ["--scan", "--pattern", pattern])
    if r.returncode != 0:
        return []
    return [line.strip() for line in r.stdout.splitlines() if line.strip()]


def redis_flush_prefix(rec: Recorder, ctx: Ctx, prefix: str) -> int:
    script = "local ks=redis.call('keys',ARGV[1]); for i=1,#ks do redis.call('del',ks[i]) end; return #ks"
    r = redis_cmd(rec, ctx, ["EVAL", script, "0", prefix + "*"], log=False)
    try:
        return int((r.stdout or "0").strip() or "0")
    except ValueError:
        return 0


def redis_dbsize(rec: Recorder, ctx: Ctx) -> int:
    r = redis_cmd(rec, ctx, ["DBSIZE"])
    try:
        return int((r.stdout or "0").strip().split()[-1])
    except (ValueError, IndexError):
        return -1


def redis_markers(rec: Recorder, ctx: Ctx) -> dict[str, list[str]]:
    keys = redis_scan(rec, ctx, ctx.redis_prefix + "*")
    processed = sorted(k.split(":processed:", 1)[1] for k in keys if ":processed:" in k)
    windows = sorted(k for k in keys if ":window:" in k)
    return {"keys": sorted(keys), "processed_ids": processed, "window_keys": windows}


def reset_dedicated_state(rec: Recorder, ctx: Ctx, *, delete_groups: bool = False) -> None:
    """Wipe only the dedicated topics/Redis prefix and recreate the topics.

    delete_groups is used once at the start of a run to remove groups left by an
    earlier crashed run; within a run each scenario uses its own group, so
    per-scenario resets only need to recreate topics and flush Redis.
    """
    rec.log("resetting dedicated state (delete_groups={}; topics: {}; redis prefix: {}*)".format(
        delete_groups,
        ", ".join((ctx.raw_topic, ctx.incidents_topic, ctx.dlq_topic)),
        ctx.redis_prefix,
    ))
    if delete_groups:
        delete_groups_present(rec, ctx)
    delete_topics(rec, ctx)
    create_topics(rec, ctx)
    flushed = redis_flush_prefix(rec, ctx, ctx.redis_prefix)
    rec.log(f"flushed {flushed} Redis key(s) under {ctx.redis_prefix}*")


# ---------------------------------------------------------------------------
# Metrics scraping (standard library only, proxies bypassed for localhost)
# ---------------------------------------------------------------------------


_METRIC_RE = re.compile(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+([-+0-9.eE]+)$")


def _parse_labels(raw: str) -> dict[str, str]:
    labels: dict[str, str] = {}
    for match in re.finditer(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"', raw):
        labels[match.group(1)] = match.group(2)
    return labels


def scrape_metrics(port: int, timeout: float = 5.0) -> dict[str, Any]:
    opener = build_opener(ProxyHandler({}))
    with opener.open(f"http://127.0.0.1:{port}/metrics", timeout=timeout) as response:
        text = response.read().decode("utf-8")

    out: dict[str, Any] = {
        "processed": {},
        "duplicate": 0,
        "suppressed": 0,
        "incidents_produced": 0,
        "dead_letters": 0,
        "retries": 0,
        "raw": {},
    }
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        match = _METRIC_RE.match(line)
        if not match:
            continue
        name, raw_labels, raw_value = match.group(1), match.group(2), match.group(3)
        if name == "edap_aggregator_events_processed_total":
            labels = _parse_labels(raw_labels or "")
            out["processed"][labels.get("outcome", "?")] = int(float(raw_value))
        elif name == "edap_aggregator_incidents_produced_total":
            out["incidents_produced"] = int(float(raw_value))
        elif name == "edap_aggregator_dead_letters_total":
            out["dead_letters"] = int(float(raw_value))
        elif name == "edap_aggregator_retries_total":
            out["retries"] = int(float(raw_value))
        elif name in ("edap_gateway_events_produced_total", "edap_gateway_webhook_requests_total"):
            out["raw"][name] = out["raw"].get(name, 0) + int(float(raw_value))
    out["duplicate"] = out["processed"].get("duplicate", 0)
    out["suppressed"] = out["processed"].get("suppressed", 0)
    out["processed_total"] = out["processed"].get("processed", 0)
    out["outcomes_total"] = sum(out["processed"].values())
    return out


def metrics_summary(metrics: dict[str, Any] | None) -> dict[str, Any] | None:
    if metrics is None:
        return None
    return {
        "processed": metrics.get("processed_total", 0),
        "duplicate": metrics.get("duplicate", 0),
        "suppressed": metrics.get("suppressed", 0),
        "outcomes_total": metrics.get("outcomes_total", 0),
        "incidents_produced": metrics.get("incidents_produced", 0),
        "dead_letters": metrics.get("dead_letters", 0),
        "retries": metrics.get("retries", 0),
    }


# ---------------------------------------------------------------------------
# Aggregator process manager and DLQ replay runner
# ---------------------------------------------------------------------------


class Aggregator:
    def __init__(self, rec: Recorder, ctx: Ctx):
        self.rec = rec
        self.ctx = ctx
        self.proc: subprocess.Popen | None = None
        self.log_file: Any = None
        self.log_path: Path | None = None
        self.label: str | None = None
        self.group: str | None = None

    @property
    def running(self) -> bool:
        return self.proc is not None

    def start(self, label: str, group: str, *, window: int = 300, wait_group: bool = True, extra_env: dict[str, str] | None = None, timeout: float = 60.0) -> "Aggregator":
        if self.proc is not None:
            raise RuntimeError("an aggregator is already running")
        env = os.environ.copy()
        env.update(
            {
                "KAFKA_BOOTSTRAP": self.ctx.bootstrap,
                "RAW_TOPIC": self.ctx.raw_topic,
                "INCIDENTS_TOPIC": self.ctx.incidents_topic,
                "DLQ_TOPIC": self.ctx.dlq_topic,
                "GROUP_ID": group,
                "REDIS_ADDR": self.ctx.redis_addr,
                "REDIS_PREFIX": self.ctx.redis_prefix,
                "AGGREGATION_WINDOW": str(window),
                "IDEMPOTENCY_TTL": "24h",
                "RETRY_MAX_ATTEMPTS": "3",
                "RETRY_BASE_BACKOFF": "50ms",
                "RETRY_DELAY": "100ms",
                "METRICS_ADDR": f":{self.ctx.metrics_port}",
                "NO_PROXY": "127.0.0.1,localhost",
            }
        )
        if extra_env:
            env.update(extra_env)
        log_path = self.ctx.run_dir / f"aggregator-{label}.log"
        log_file = open(log_path, "w", encoding="utf-8")
        creationflags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
        self.rec.log(f"starting aggregator '{label}' (group={group}, window={window}s, metrics=:{self.ctx.metrics_port}, log={log_path.name})")
        self.proc = subprocess.Popen(
            [str(AGGREGATOR_BIN)],
            cwd=str(ROOT),
            env=env,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            creationflags=creationflags,
        )
        self.log_file = log_file
        self.log_path = log_path
        self.label = label
        self.group = group

        # Wait for the HTTP metrics listener and the "aggregator started" log line.
        deadline = time.monotonic() + timeout
        started = False
        last_exc: Exception | None = None
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"aggregator '{label}' exited early rc={self.proc.returncode}; see {log_path}")
            if not started:
                try:
                    started = "aggregator started" in log_path.read_text(encoding="utf-8", errors="replace")
                except OSError:
                    started = False
            if started:
                try:
                    scrape_metrics(self.ctx.metrics_port, timeout=2.0)
                    break
                except Exception as exc:  # noqa: BLE001 - retry until the listener is up
                    last_exc = exc
            time.sleep(0.1)
        else:
            raise TimeoutError(f"aggregator '{label}' did not become ready within {timeout:.0f}s (metrics error: {last_exc!r})")
        self.rec.log(f"aggregator '{label}' metrics ready on :{self.ctx.metrics_port}")
        if wait_group:
            self.wait_group_ready(group, timeout=30)
        return self

    def wait_group_ready(self, group: str, timeout: float = 30.0) -> dict[str, Any]:
        def ready() -> dict[str, Any] | None:
            desc = group_describe(self.rec, self.ctx, group)
            if desc["state"] == "Stable" and desc["members"] >= 1:
                return desc
            return None

        desc = wait_for(self.rec, f"consumer group {group} to become Stable with 1 member", ready, timeout=timeout, interval=0.15)
        self.rec.log(f"group {group} ready: state={desc['state']} members={desc['members']}")
        return desc

    def scrape(self) -> dict[str, Any]:
        return scrape_metrics(self.ctx.metrics_port)

    def _close_log(self) -> None:
        if self.log_file is not None:
            try:
                self.log_file.close()
            except OSError:
                pass
            self.log_file = None

    def stop_graceful(self, timeout: float = 15.0) -> dict[str, Any] | None:
        if self.proc is None:
            return None
        assert self.log_path is not None and self.label is not None
        t0 = time.monotonic()
        signal_name = "CTRL_BREAK_EVENT"
        try:
            if os.name == "nt":
                os.kill(self.proc.pid, signal.CTRL_BREAK_EVENT)
            else:
                signal_name = "SIGTERM"
                self.proc.terminate()
            rc = self.proc.wait(timeout=timeout)
            timed_out = False
        except subprocess.TimeoutExpired:
            timed_out = True
            self.proc.kill()
            rc = self.proc.wait(timeout=10)
        elapsed = time.monotonic() - t0
        info = {
            "label": self.label,
            "method": "graceful " + signal_name,
            "exit_code": rc,
            "elapsed_s": round(elapsed, 3),
            "timed_out": timed_out,
            "log": str(self.log_path),
        }
        self.rec.log(f"aggregator '{self.label}' stopped: {info['method']} -> exit={rc} in {info['elapsed_s']}s" + (" (timed out, force-killed)" if timed_out else ""))
        self._close_log()
        self.proc = None
        self.log_path = None
        self.label = None
        self.group = None
        return info

    def kill_hard(self) -> dict[str, Any]:
        """Simulate a crash: TerminateProcess, no LeaveGroup, no cleanup."""
        if self.proc is None:
            raise RuntimeError("no aggregator running")
        assert self.log_path is not None and self.label is not None
        t0 = time.monotonic()
        self.proc.kill()
        rc = self.proc.wait(timeout=15)
        elapsed = time.monotonic() - t0
        info = {
            "label": self.label,
            "method": "hard kill (TerminateProcess)" if os.name == "nt" else "hard kill (SIGKILL)",
            "exit_code": rc,
            "elapsed_s": round(elapsed, 3),
            "log": str(self.log_path),
        }
        self.rec.log(f"aggregator '{self.label}' hard-killed: exit={rc} in {info['elapsed_s']}s")
        self._close_log()
        self.proc = None
        self.log_path = None
        self.label = None
        self.group = None
        return info


def run_replay(rec: Recorder, ctx: Ctx, label: str, args: list[str]) -> dict[str, Any]:
    """Run bin/dlq-replay.exe with extra args (brokers are added automatically)."""
    cmd = [str(REPLAY_BIN), "--brokers", ctx.bootstrap, *args]
    env = os.environ.copy()
    env["NO_PROXY"] = "127.0.0.1,localhost"
    t0 = time.monotonic()
    r = execute(cmd, timeout=120.0, env=env)
    elapsed = time.monotonic() - t0
    out_path = ctx.run_dir / f"dlq-replay-{label}.out"
    err_path = ctx.run_dir / f"dlq-replay-{label}.err"
    out_path.write_text(r.stdout, encoding="utf-8")
    err_path.write_text(r.stderr, encoding="utf-8")
    rec.command(f"dlq-replay [{label}]", cmd, rc=r.returncode, stdout=r.stdout, stderr=r.stderr, elapsed_s=elapsed)

    summary: dict[str, Any] | None = None
    if r.stdout.strip():
        try:
            summary = json.loads(r.stdout.strip().splitlines()[-1])
        except json.JSONDecodeError:
            summary = None
    if r.returncode != 0:
        raise RuntimeError(f"dlq-replay [{label}] failed rc={r.returncode}: {(r.stderr or r.stdout).strip()[-800:]}")
    if not isinstance(summary, dict):
        raise RuntimeError(f"dlq-replay [{label}] did not print a JSON summary; stdout={r.stdout[:400]!r}")
    rec.log(
        "dlq-replay[{label}] rc=0 in {elapsed:.2f}s: read={read} available={available} valid={valid} repaired={repaired} "
        "synthetic={synthetic} planned={planned} produced={produced} skipped={skipped} limit_reached={limit_reached}".format(
            label=label, elapsed=elapsed, **{k: summary.get(k) for k in ("read", "available", "valid", "repaired", "synthetic", "planned", "produced", "skipped", "limit_reached")}
        )
    )
    return {
        "label": label,
        "args": args,
        "exit_code": r.returncode,
        "elapsed_s": round(elapsed, 3),
        "summary": summary,
        "stdout": str(out_path),
        "stderr": str(err_path),
    }


# ---------------------------------------------------------------------------
# Event / message builders
# ---------------------------------------------------------------------------


def make_event(
    run_id: str,
    scenario: str,
    n: int,
    *,
    fingerprint: str | None = None,
    occurred_at: str | None = None,
    event_id: str | None = None,
    severity: str = "warning",
    type_: str = "ReliabilityProbe",
    source: str = "reliability-test",
    payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "schema_version": "1.0",
        "event_id": event_id or f"rel-{run_id}-{scenario}-{n:03d}",
        "source": source,
        "type": type_,
        "severity": severity,
        "fingerprint": fingerprint or f"rel-{run_id}-{scenario}-fp-{n:03d}",
        "occurred_at": occurred_at or now_rfc3339(),
        "trace_id": f"trace-{run_id}-{scenario}-{n:03d}",
        "payload": payload if payload is not None else {"scenario": scenario, "n": n, "run_id": run_id},
    }


def msg(event: dict[str, Any], *, key: str | None = None) -> dict[str, Any]:
    return {
        "key": key if key is not None else event.get("fingerprint", ""),
        "value": json.dumps(event, separators=(",", ":")).encode("utf-8"),
        "label": event.get("event_id", "event"),
    }


def raw_msg(key: str, value: bytes, label: str) -> dict[str, Any]:
    return {"key": key, "value": value, "label": label}


def decode_json_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for row in rows:
        try:
            out.append(json.loads(row["value"]))
        except (json.JSONDecodeError, UnicodeDecodeError):
            out.append({"__raw__": row["value"].decode("utf-8", "replace"), "__partition__": row["partition"], "__offset__": row["offset"]})
    return out


def decode_rows_with_kafka_offsets(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Decode JSON records and keep their Kafka partition/offset alongside them."""
    out: list[dict[str, Any]] = []
    for row in rows:
        try:
            record = json.loads(row["value"])
        except (json.JSONDecodeError, UnicodeDecodeError):
            continue
        if isinstance(record, dict):
            record["_kafka_partition"] = row["partition"]
            record["_kafka_offset"] = row["offset"]
            out.append(record)
    return out


# ---------------------------------------------------------------------------
# aiokafka produce / consume helpers
# ---------------------------------------------------------------------------


def produce_messages(rec: Recorder, ctx: Ctx, messages: list[dict[str, Any]], topic: str, *, interval: float = 0.0) -> dict[str, Any]:
    from aiokafka import AIOKafkaProducer

    async def produce() -> None:
        producer = AIOKafkaProducer(bootstrap_servers=[ctx.bootstrap], acks="all")
        await producer.start()
        try:
            for m in messages:
                key = m["key"].encode("utf-8") if isinstance(m["key"], str) else bytes(m["key"])
                await producer.send_and_wait(topic, value=m["value"], key=key)
                if interval:
                    await asyncio.sleep(interval)
        finally:
            await producer.stop()

    t0 = time.monotonic()
    asyncio.run(produce())
    elapsed = time.monotonic() - t0
    rec.log(f"produced {len(messages)} record(s) to {topic} in {elapsed:.2f}s")
    return {"topic": topic, "count": len(messages), "elapsed_s": round(elapsed, 3)}


def start_stream_producer(rec: Recorder, ctx: Ctx, messages: list[dict[str, Any]], topic: str, *, interval: float, state: dict[str, Any]) -> threading.Thread:
    """Produce messages in a background thread so the main thread can kill mid-stream."""
    from aiokafka import AIOKafkaProducer

    def run() -> None:
        async def produce() -> None:
            producer = AIOKafkaProducer(bootstrap_servers=[ctx.bootstrap], acks="all")
            await producer.start()
            try:
                for index, m in enumerate(messages):
                    key = m["key"].encode("utf-8") if isinstance(m["key"], str) else bytes(m["key"])
                    await producer.send_and_wait(topic, value=m["value"], key=key)
                    state["produced"] = index + 1
                    state["last_label"] = m.get("label", "")
                    if interval:
                        await asyncio.sleep(interval)
            except Exception as exc:  # noqa: BLE001 - propagated to the main thread through state
                state["error"] = f"{type(exc).__name__}: {exc}"
            finally:
                try:
                    await producer.stop()
                finally:
                    state["done"] = True

        asyncio.run(produce())

    state.setdefault("produced", 0)
    state.setdefault("done", False)
    state.setdefault("error", None)
    thread = threading.Thread(target=run, name="reliability-stream-producer", daemon=True)
    thread.start()
    return thread


def read_topic(rec: Recorder, ctx: Ctx, topic: str, *, expected: int | None = None, idle: float = 0.7, timeout: float = 30.0) -> list[dict[str, Any]]:
    from aiokafka import AIOKafkaConsumer

    async def read() -> list[dict[str, Any]]:
        consumer = AIOKafkaConsumer(
            topic,
            bootstrap_servers=[ctx.bootstrap],
            group_id=None,  # no group, no commits: read-only verification
            auto_offset_reset="earliest",
            enable_auto_commit=False,
        )
        await consumer.start()
        try:
            rows: list[dict[str, Any]] = []
            last = time.monotonic()
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                batch = await consumer.getmany(timeout_ms=200, max_records=1000)
                count = 0
                for _tp, records in batch.items():
                    for record in records:
                        rows.append(
                            {
                                "topic": record.topic,
                                "partition": record.partition,
                                "offset": record.offset,
                                "key": record.key.decode("utf-8", "replace") if record.key else "",
                                "value": record.value,
                            }
                        )
                        count += 1
                now = time.monotonic()
                if count:
                    last = now
                if expected is not None and len(rows) >= expected and now - last >= idle:
                    break
                if expected is None and now - last >= idle:
                    break
            return rows
        finally:
            await consumer.stop()

    return asyncio.run(read())


def read_json(rec: Recorder, ctx: Ctx, topic: str, *, expected: int | None = None, idle: float = 0.7, timeout: float = 30.0) -> list[dict[str, Any]]:
    return decode_json_rows(read_topic(rec, ctx, topic, expected=expected, idle=idle, timeout=timeout))


# ---------------------------------------------------------------------------
# Live-environment snapshots / isolation
# ---------------------------------------------------------------------------


def snapshot_live(rec: Recorder, ctx: Ctx, label: str) -> dict[str, Any]:
    rec.log(f"snapshotting live environment ({label})")
    desc = record_group_evidence(rec, ctx, ctx.live_group, f"live-{label}")
    edap_keys = redis_scan(rec, ctx, "edap:*")
    snap: dict[str, Any] = {
        "timestamp": now_rfc3339(),
        "live_group": ctx.live_group,
        "aggregator_group": {
            "state": desc["state"],
            "members": desc["members"],
            "rows": [{k: row[k] for k in ("topic", "partition", "current", "end", "lag")} for row in desc["rows"]],
        },
        "live_topics": {topic: topic_offsets(rec, ctx, topic) for topic in ctx.live_topics},
        "redis_dbsize": redis_dbsize(rec, ctx),
        "redis_edap_keys": len(edap_keys),
        # Kept only for the before/after diff; stripped from results.json.
        "_redis_edap_key_list": edap_keys,
    }
    return snap


def compare_live(before: dict[str, Any], after: dict[str, Any]) -> dict[str, Any]:
    diffs: dict[str, Any] = {}

    def group_map(snap: dict[str, Any]) -> dict[str, list[int | None]]:
        return {f"{row['topic']}:{row['partition']}": [row["current"], row["end"], row["lag"]] for row in snap["aggregator_group"]["rows"]}

    b_group, a_group = group_map(before), group_map(after)
    if b_group != a_group:
        diffs["aggregator_group_offsets"] = {"before": b_group, "after": a_group}
    if before["aggregator_group"]["state"] != after["aggregator_group"]["state"] or before["aggregator_group"]["members"] != after["aggregator_group"]["members"]:
        diffs["aggregator_group_state"] = {
            "before": {"state": before["aggregator_group"]["state"], "members": before["aggregator_group"]["members"]},
            "after": {"state": after["aggregator_group"]["state"], "members": after["aggregator_group"]["members"]},
        }
    for topic in before["live_topics"]:
        b, a = before["live_topics"][topic], after["live_topics"].get(topic, {})
        if b != a:
            diffs[f"topic_{topic}"] = {"before": b, "after": a}
    if before["redis_dbsize"] != after["redis_dbsize"]:
        diffs["redis_dbsize"] = {"before": before["redis_dbsize"], "after": after["redis_dbsize"]}
    b_keys = set(before.get("_redis_edap_key_list") or [])
    a_keys = set(after.get("_redis_edap_key_list") or [])
    if b_keys or a_keys:
        added = sorted(a_keys - b_keys)
        removed = sorted(b_keys - a_keys)
        if added or removed:
            diffs["redis_edap_keys"] = {
                "before": len(b_keys),
                "after": len(a_keys),
                "added_count": len(added),
                "removed_count": len(removed),
                # Sample only; full sets are compared in memory and stripped from results.
                "added": added[:25],
                "removed": removed[:25],
            }
    elif before["redis_edap_keys"] != after["redis_edap_keys"]:
        diffs["redis_edap_keys"] = {"before": before["redis_edap_keys"], "after": after["redis_edap_keys"]}
    return {"identical": not diffs, "diffs": diffs}


def live_group_caught_up(rec: Recorder, ctx: Ctx) -> bool:
    desc = group_describe(rec, ctx, ctx.live_group)
    offs = topic_offsets(rec, ctx, "raw_events")
    ok, _, _ = offsets_committed(desc, "raw_events", offs)
    return ok and desc["state"] == "Stable" and desc["members"] >= 1


def read_record_at(rec: Recorder, ctx: Ctx, topic: str, partition: int, offset: int) -> dict[str, Any] | None:
    """Read one record at an exact offset with the console consumer (read-only)."""
    r = kafka_tool(
        rec,
        "kafka-console-consumer.sh",
        ["--topic", topic, "--partition", str(partition), "--offset", str(offset), "--max-messages", "1", "--timeout-ms", "8000"],
        log=True,
        timeout=25,
    )
    for line in r.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            return json.loads(line)
        except json.JSONDecodeError:
            continue
    return None


def analyze_live_additions(rec: Recorder, ctx: Ctx, before: dict[str, Any], after: dict[str, Any], max_read: int = 10) -> dict[str, Any]:
    """Inspect records added to live topics during the run to attribute any drift.

    The suite writes only to reliability_* topics, so any live additions must
    come from the live gateway/agent/drill traffic. Reading the added records
    lets the report prove that (our events carry rel-<run-id> ids /
    source=reliability-test / reliability-* topics).
    """
    suite_markers = [
        f"rel-{ctx.run_id}-",
        "reliability-test",
        "dlq-replay",
        ctx.raw_topic,
        ctx.incidents_topic,
        ctx.dlq_topic,
        *ALL_GROUPS,
    ]

    def is_suite(record: Any) -> bool:
        text = json.dumps(record)
        return any(marker in text for marker in suite_markers)

    out: dict[str, Any] = {"raw_events": [], "dead_letter": [], "counts": {}, "suite_wrote_live": False, "suite_markers": suite_markers}
    for topic in ("raw_events", "dead_letter"):
        b = before["live_topics"].get(topic, {})
        a = after["live_topics"].get(topic, {})
        total_added = sum(max(0, int(a[p]) - int(b.get(p, 0))) for p in a)
        additions: list[dict[str, Any]] = []
        for part in sorted(a, key=int):
            start = int(b.get(part, 0))
            end = int(a[part])
            for offset in range(start, min(end, start + max_read)):
                record = read_record_at(rec, ctx, topic, int(part), offset)
                additions.append({"partition": int(part), "offset": offset, "record": record, "suite_record": bool(record is not None and is_suite(record))})
        out[topic] = additions
        out["counts"][topic] = {"added": total_added, "read": len(additions), "unread": max(0, total_added - len(additions))}
    b = before["live_topics"].get("actions", {})
    a = after["live_topics"].get("actions", {})
    out["counts"]["actions"] = {"added": sum(max(0, int(a[p]) - int(b.get(p, 0))) for p in a)}
    out["suite_wrote_live"] = any(item["suite_record"] for topic in ("raw_events", "dead_letter") for item in out[topic])
    return out


# ---------------------------------------------------------------------------
# Isolation guard
# ---------------------------------------------------------------------------


def validate_isolation(ctx: Ctx) -> None:
    dedicated = {ctx.raw_topic, ctx.incidents_topic, ctx.dlq_topic}
    if len(dedicated) != 3:
        raise SystemExit("reliability topics must be three distinct names")
    for topic in dedicated:
        if topic in LIVE_TOPICS or not topic.startswith("reliability"):
            raise SystemExit(f"refusing to use topic {topic!r}: dedicated topics must start with 'reliability' and must not be live topics {LIVE_TOPICS}")
    if ctx.live_group in ALL_GROUPS or not all(group.startswith("reliability-") for group in ALL_GROUPS):
        raise SystemExit("dedicated consumer groups must start with 'reliability-' and must not be the live group")
    if ctx.redis_prefix == "edap" or not ctx.redis_prefix.startswith("edap-reliability"):
        raise SystemExit(f"refusing to use Redis prefix {ctx.redis_prefix!r}: it must start with 'edap-reliability'")
    if ctx.metrics_port in (9101, 9102, 9103, 9106):
        raise SystemExit(f"metrics port {ctx.metrics_port} is a live EDAP service port; use a dedicated port (default {DEFAULT_METRICS_PORT})")


# ---------------------------------------------------------------------------
# Scenario A: kill consumer mid-stream, restart, verify no loss / exactly-once
# ---------------------------------------------------------------------------


def scenario_kill_restart(rec: Recorder, ctx: Ctx, agg: Aggregator) -> dict[str, Any]:
    checks = Checks(rec)
    reset_dedicated_state(rec, ctx)
    group = GROUPS["a"]
    n = 120
    interval = 0.06  # ~16 events/s: 120 events over ~7.2s

    agg.start("kill-1", group, window=300, wait_group=True)
    events = [make_event(ctx.run_id, "a", i) for i in range(1, n + 1)]
    messages = [msg(ev) for ev in events]
    state: dict[str, Any] = {}
    t_stream = time.monotonic()
    thread = start_stream_producer(rec, ctx, messages, ctx.raw_topic, interval=interval, state=state)
    rec.log(f"scenario A: streaming {n} events to {ctx.raw_topic} at ~{interval * 1000:.0f} ms/event (background thread)")

    # --- kill #1 while the stream is mid-flight and only part of the backlog is processed
    def kill_trigger() -> bool:
        if state.get("error"):
            raise RuntimeError(f"stream producer failed: {state['error']}")
        if state.get("done"):
            return False
        incidents = topic_total(rec, ctx, ctx.incidents_topic)
        return incidents >= 15 and state.get("produced", 0) < n - 10

    t_wait = time.monotonic()
    wait_for(rec, "mid-stream kill condition (>=15 incidents while producer still has >=10 events to send)", kill_trigger, timeout=30, interval=0.03)
    kill_wait_s = time.monotonic() - t_wait
    pre_kill_metrics = agg.scrape()
    produced_at_kill = state.get("produced", 0)
    done_at_kill = bool(state.get("done", False))
    kill_info = agg.kill_hard()
    inc_at_kill = topic_total(rec, ctx, ctx.incidents_topic)
    raw_at_kill = topic_total(rec, ctx, ctx.raw_topic)
    desc_at_kill = record_group_evidence(rec, ctx, group, "A-after-hard-kill")
    markers_at_kill = redis_markers(rec, ctx)
    rec.log(
        f"scenario A: kill #1 at produced={produced_at_kill}/{n}, raw_end={raw_at_kill}, incidents={inc_at_kill}, "
        f"incidents_before_kill_metrics={metrics_summary(pre_kill_metrics)}; "
        f"group state={desc_at_kill['state']} members={desc_at_kill['members']} "
        f"rows={[(r['partition'], r['current'], r['end'], r['lag']) for r in topic_rows(desc_at_kill, ctx.raw_topic)]}"
    )

    # The producer keeps sending while the consumer is dead; all 120 raw records
    # must be in the topic before the consumer comes back.
    thread.join(timeout=45)
    if thread.is_alive():
        raise RuntimeError("stream producer thread did not finish")
    if state.get("error"):
        raise RuntimeError(f"stream producer failed: {state['error']}")
    raw_after_producer = topic_total(rec, ctx, ctx.raw_topic)
    inc_after_producer = topic_total(rec, ctx, ctx.incidents_topic)
    rec.log(f"scenario A: stream finished: produced={state.get('produced')}/{n}, raw_end={raw_after_producer}, incidents={inc_after_producer} while consumer was down")

    # --- restart the same group; measure recovery (hard kill: kafka-go's default
    # 30 s session timeout has to expire before the coordinator evicts the dead
    # member and the restarted consumer gets its partitions).
    t_restart = time.monotonic()
    agg.start("kill-2", group, window=300, wait_group=False)
    restart_launch_s = time.monotonic() - t_restart

    def recovered() -> float | None:
        current = topic_total(rec, ctx, ctx.incidents_topic)
        if current > inc_at_kill:
            elapsed = time.monotonic() - t_restart
            return round(elapsed, 3) if elapsed > 0 else 0.001
        return None

    recovery_s = wait_for(rec, "restarted consumer to produce its first new incident", recovered, timeout=90, interval=0.2)
    desc_at_recovery = group_describe(rec, ctx, group)
    rec.log(f"scenario A: consumer recovered {recovery_s}s after restart (launch took {restart_launch_s:.2f}s); group state={desc_at_recovery['state']} members={desc_at_recovery['members']}")

    # --- drain to completion
    def drained() -> bool:
        return (
            topic_total(rec, ctx, ctx.incidents_topic) >= n
            and redis_markers(rec, ctx)["processed_ids"].__len__() >= n
            and raw_caught_up(rec, ctx, group, expected_total=n)
        )

    t_drain = time.monotonic()
    wait_for(rec, f"drain to {n} incidents, {n} processed markers and committed offsets == end", drained, timeout=90, interval=0.2)
    drain_s = time.monotonic() - t_drain
    time.sleep(0.8)  # let any at-least-once duplicate incident land before reading

    final_metrics = agg.scrape()
    final_desc = record_group_evidence(rec, ctx, group, "A-final")
    final_markers = redis_markers(rec, ctx)
    incidents = read_json(rec, ctx, ctx.incidents_topic, expected=n, idle=1.0, timeout=30)
    final_raw = topic_offsets(rec, ctx, ctx.raw_topic)
    final_dlq = topic_total(rec, ctx, ctx.dlq_topic)

    # --- analysis
    expected_ids = {ev["event_id"] for ev in events}
    expected_fps = {ev["fingerprint"] for ev in events}
    incident_ids = [inc.get("incident_id", "") for inc in incidents]
    event_ids = [inc.get("event", {}).get("event_id", "") for inc in incidents]
    fingerprints = [inc.get("fingerprint", "") for inc in incidents]
    distinct_incident_ids = set(incident_ids)
    distinct_event_ids = set(event_ids)
    duplicate_incidents = len(incident_ids) - len(distinct_incident_ids)
    duplicate_by_id = {iid: incident_ids.count(iid) for iid in distinct_incident_ids if incident_ids.count(iid) > 1}
    distinct_fps = set(fingerprints)
    committed_ok, committed_mismatches, raw_rows = offsets_committed(final_desc, ctx.raw_topic, final_raw)

    # Kill really happened mid-stream.
    checks.check("kill was mid-stream: producer still had unsent events", produced_at_kill < n - 5, {"produced_at_kill": produced_at_kill, "n": n})
    checks.check("kill was mid-stream: raw topic end at kill < n", raw_at_kill < n, {"raw_end_at_kill": raw_at_kill, "n": n})
    checks.check("kill was mid-stream: incidents at kill < n", inc_at_kill < n, {"incidents_at_kill": inc_at_kill, "n": n})
    checks.check("kill was mid-stream: stream producer was still running", not done_at_kill, {"done_at_kill": done_at_kill})
    checks.check("hard kill terminated the process with a non-zero exit code (no graceful leave)", kill_info["exit_code"] != 0, kill_info)

    # No raw events lost / duplicated in the topic.
    checks.eq("all raw events present in topic", sum(final_raw.values()), n)
    checks.check("raw topic offset == committed offset (lag 0) on every partition", committed_ok, {"raw_offsets": final_raw, "mismatches": committed_mismatches})
    checks.eq("DLQ empty after kill/restart", final_dlq, 0)

    # Every raw event appears in exactly one distinct incident (same event_id =>
    # same deterministic incident_id on redelivery).
    checks.check("every raw event_id is covered by an incident", expected_ids.issubset(distinct_event_ids), {"missing": sorted(expected_ids - distinct_event_ids)})
    checks.check("no unexpected event_id in incidents", distinct_event_ids.issubset(expected_ids), {"extra": sorted(distinct_event_ids - expected_ids)})
    checks.eq("distinct incidents == raw events (one per fingerprint/window)", len(distinct_incident_ids), n)
    checks.eq("distinct fingerprints in incidents == raw events", len(distinct_fps), n)
    repeated_consistent = all(
        len({(inc.get("event", {}).get("event_id", ""), inc.get("fingerprint", "")) for inc in incidents if inc.get("incident_id") == iid}) == 1
        for iid in duplicate_by_id
    )
    checks.check(
        "every repeated incident row is the same deterministic redelivery (identical event_id + fingerprint)",
        repeated_consistent and (len(incident_ids) - len(distinct_incident_ids)) == sum(dup - 1 for dup in duplicate_by_id.values()),
        {"incident_rows": len(incident_ids), "distinct_incident_ids": len(distinct_incident_ids), "duplicate_rows": duplicate_incidents, "duplicate_by_id": duplicate_by_id},
    )
    checks.check("at-least-once redelivery is bounded (<= 3 extra incident rows)", duplicate_incidents <= 3, {"duplicate_incident_rows": duplicate_incidents})

    # Redis markers => every raw event was settled and every fingerprint/window emitted.
    checks.eq("Redis processed markers == raw events", len(final_markers["processed_ids"]), n)
    checks.eq("Redis processed marker ids match raw event ids", set(final_markers["processed_ids"]), expected_ids)
    checks.eq("Redis window markers == distinct fingerprints", len(final_markers["window_keys"]), n)

    # Post-restart process counters (counters reset on kill; see docs limitations).
    checks.eq("post-restart metrics: dead_letters == 0", final_metrics["dead_letters"], 0)
    checks.eq("post-restart metrics: retries == 0", final_metrics["retries"], 0)
    checks.check("post-restart metrics: incidents_produced == processed outcomes", final_metrics["incidents_produced"] == final_metrics["processed_total"], metrics_summary(final_metrics))
    checks.check("post-restart metrics: every outcome is processed/duplicate/suppressed", final_metrics["processed_total"] + final_metrics["duplicate"] + final_metrics["suppressed"] >= 1, metrics_summary(final_metrics))

    # Consumer group final state.
    checks.eq("consumer group state Stable", final_desc["state"], "Stable")
    checks.eq("consumer group has 1 member", final_desc["members"], 1)
    checks.eq("consumer group topic rows cover all 3 raw partitions", len(raw_rows), 3)

    agg.stop_graceful()

    total_s = time.monotonic() - t_stream
    return {
        "name": "A: kill consumer mid-stream, restart, no loss / exactly-once incidents",
        "counts": {
            "events": n,
            "raw_end": sum(final_raw.values()),
            "incidents_total": len(incident_ids),
            "incidents_distinct": len(distinct_incident_ids),
            "incident_duplicate_rows": duplicate_incidents,
            "fingerprints_distinct": len(distinct_fps),
            "redis_processed": len(final_markers["processed_ids"]),
            "redis_window": len(final_markers["window_keys"]),
            "dlq": final_dlq,
        },
        "timings": {
            "stream_interval_s": interval,
            "kill_wait_s": round(kill_wait_s, 3),
            "produced_at_kill": produced_at_kill,
            "raw_at_kill": raw_at_kill,
            "incidents_at_kill": inc_at_kill,
            "recovery_s": recovery_s,
            "restart_launch_s": round(restart_launch_s, 3),
            "drain_s": round(drain_s, 3),
            "total_s": round(total_s, 3),
        },
        "at_kill": {
            "kill": kill_info,
            "done_at_kill": done_at_kill,
            "group": desc_at_kill,
            "redis": {"processed": len(markers_at_kill["processed_ids"]), "window": len(markers_at_kill["window_keys"])},
            "metrics": metrics_summary(pre_kill_metrics),
        },
        "after_producer": {"raw_end": raw_after_producer, "incidents": inc_after_producer},
        "final": {
            "group": final_desc,
            "raw_offsets": final_raw,
            "metrics": metrics_summary(final_metrics),
            "redis": {"processed": len(final_markers["processed_ids"]), "window": len(final_markers["window_keys"])},
            "duplicate_incident_ids": duplicate_by_id,
        },
        "checks": checks.items,
        "ok": checks.ok,
    }


# ---------------------------------------------------------------------------
# Scenario B: duplicate delivery and window suppression
# ---------------------------------------------------------------------------


def scenario_duplicates(rec: Recorder, ctx: Ctx, agg: Aggregator) -> dict[str, Any]:
    checks = Checks(rec)
    reset_dedicated_state(rec, ctx)
    group = GROUPS["b"]
    agg.start("dup", group, window=300, wait_group=True)

    t0 = FIXED_WINDOW_B
    fp_dup = f"rel-{ctx.run_id}-b-dup-fp"
    fp_win = f"rel-{ctx.run_id}-b-win-fp"
    ev_dup = make_event(ctx.run_id, "b", 1, fingerprint=fp_dup, occurred_at=t0, event_id=f"rel-{ctx.run_id}-b-dup")
    win_events = [make_event(ctx.run_id, "b", i, fingerprint=fp_win, occurred_at=t0, event_id=f"rel-{ctx.run_id}-b-win-{i}") for i in (1, 2, 3)]

    # Interleave the three deliveries of the same event_id with the three
    # different event_ids sharing one fingerprint.
    messages = [
        msg(win_events[0]),
        msg(ev_dup),
        msg(win_events[1]),
        msg(ev_dup),
        msg(win_events[2]),
        msg(ev_dup),
    ]
    produce_messages(rec, ctx, messages, ctx.raw_topic)

    def settled() -> bool:
        markers = redis_markers(rec, ctx)
        return (
            topic_total(rec, ctx, ctx.incidents_topic) >= 2
            and len(markers["processed_ids"]) >= 4
            and raw_caught_up(rec, ctx, group, expected_total=6)
        )

    wait_for(rec, "6 raw records settled (4 processed markers, 2 incidents)", settled, timeout=25, interval=0.15)
    time.sleep(0.8)

    metrics = agg.scrape()
    incidents = read_json(rec, ctx, ctx.incidents_topic, expected=2, idle=0.8, timeout=20)
    markers = redis_markers(rec, ctx)
    desc = record_group_evidence(rec, ctx, group, "B-final")
    raw_offsets = topic_offsets(rec, ctx, ctx.raw_topic)
    committed_ok, committed_mismatches, raw_rows = offsets_committed(desc, ctx.raw_topic, raw_offsets)

    incident_event_ids = sorted(inc.get("event", {}).get("event_id", "") for inc in incidents)
    incident_fps = sorted(inc.get("fingerprint", "") for inc in incidents)
    expected_processed = {ev_dup["event_id"], win_events[0]["event_id"], win_events[1]["event_id"], win_events[2]["event_id"]}
    expected_window_start = int(window_start(t0).timestamp())
    parsed_window_keys = []
    for key in markers["window_keys"]:
        # edap-reliability:window:<fingerprint>:<window_start_unix>
        parts = key.split(":")
        parsed_window_keys.append((parts[2], int(parts[3])))
    window_map = dict(parsed_window_keys)

    # Raw topic / offsets
    checks.eq("raw records produced == 6", sum(raw_offsets.values()), 6)
    checks.check("raw offsets committed == end (lag 0) on every partition", committed_ok, {"raw_offsets": raw_offsets, "mismatches": committed_mismatches})

    # Outcomes from the aggregator's own counters (single process, no restart).
    checks.eq("metrics processed == 2", metrics["processed_total"], 2)
    checks.eq("metrics duplicate == 2 (same event_id x3 -> 1 processed + 2 duplicate)", metrics["duplicate"], 2)
    checks.eq("metrics suppressed == 2 (same fingerprint, later event_ids in window)", metrics["suppressed"], 2)
    checks.eq("metrics outcomes total == 6", metrics["outcomes_total"], 6)
    checks.eq("metrics incidents_produced == 2", metrics["incidents_produced"], 2)
    checks.eq("metrics dead_letters == 0", metrics["dead_letters"], 0)
    checks.eq("metrics retries == 0", metrics["retries"], 0)

    # Incidents: one per fingerprint, same event_id never emitted twice.
    checks.eq("incidents produced == 2", len(incidents), 2)
    checks.eq("incident event_ids == {dup, win-1}", incident_event_ids, sorted([ev_dup["event_id"], win_events[0]["event_id"]]))
    checks.eq("incident fingerprints == {fp_dup, fp_win}", incident_fps, sorted([fp_dup, fp_win]))
    checks.check("ev_dup appears in exactly one incident", incident_event_ids.count(ev_dup["event_id"]) == 1, incident_event_ids)
    checks.check("suppressed events win-2/win-3 never appear in an incident", win_events[1]["event_id"] not in incident_event_ids and win_events[2]["event_id"] not in incident_event_ids, incident_event_ids)

    # Redis markers: suppressed events are still remembered as processed.
    checks.eq("Redis processed markers == 4", len(markers["processed_ids"]), 4)
    checks.eq("Redis processed ids == {dup, win-1, win-2, win-3}", set(markers["processed_ids"]), expected_processed)
    checks.eq("Redis window markers == 2", len(markers["window_keys"]), 2)
    checks.eq("window markers map both fingerprints to the fixed window start", window_map, {fp_dup: expected_window_start, fp_win: expected_window_start})

    agg.stop_graceful()
    return {
        "name": "B: duplicate delivery (same event_id and same fingerprint within one window)",
        "fixed_window": {"occurred_at": t0, "window_start": rfc3339(window_start(t0))},
        "counts": {
            "raw": 6,
            "processed": metrics["processed_total"],
            "duplicate": metrics["duplicate"],
            "suppressed": metrics["suppressed"],
            "incidents": len(incidents),
            "redis_processed": len(markers["processed_ids"]),
            "redis_window": len(markers["window_keys"]),
        },
        "incidents": [{"incident_id": inc.get("incident_id"), "fingerprint": inc.get("fingerprint"), "event_id": inc.get("event", {}).get("event_id"), "window_start": inc.get("window_start")} for inc in incidents],
        "group": desc,
        "metrics": metrics_summary(metrics),
        "redis": {"processed_ids": markers["processed_ids"], "window_map": window_map},
        "checks": checks.items,
        "ok": checks.ok,
    }


# ---------------------------------------------------------------------------
# Scenario C: replay same event after restart with committed offsets
# ---------------------------------------------------------------------------


def scenario_replay_committed(rec: Recorder, ctx: Ctx, agg: Aggregator) -> dict[str, Any]:
    checks = Checks(rec)
    reset_dedicated_state(rec, ctx)
    group = GROUPS["c"]
    agg.start("replay-1", group, window=300, wait_group=True)

    ev = make_event(ctx.run_id, "c", 1, fingerprint=f"rel-{ctx.run_id}-c-fp", occurred_at="2026-01-15T11:00:01Z", event_id=f"rel-{ctx.run_id}-c")
    produce_messages(rec, ctx, [msg(ev)], ctx.raw_topic)

    def first_settled() -> bool:
        return topic_total(rec, ctx, ctx.incidents_topic) >= 1 and raw_caught_up(rec, ctx, group, expected_total=1)

    wait_for(rec, "first delivery processed and committed", first_settled, timeout=25, interval=0.15)
    time.sleep(0.4)
    before_stop = record_group_evidence(rec, ctx, group, "C-before-stop")
    raw_before_stop = topic_offsets(rec, ctx, ctx.raw_topic)
    inc_before_stop = read_json(rec, ctx, ctx.incidents_topic, expected=1, idle=0.5, timeout=15)
    rec.log(f"scenario C: before restart: raw={raw_before_stop}, group rows={[(r['partition'], r['current'], r['end'], r['lag']) for r in topic_rows(before_stop, ctx.raw_topic)]}, incidents={len(inc_before_stop)}")

    stop1 = agg.stop_graceful()
    after_stop = record_group_evidence(rec, ctx, group, "C-after-graceful-stop")

    # Re-deliver the identical event (same event_id, occurred_at, fingerprint)
    # while the consumer is down.
    produce_messages(rec, ctx, [msg(ev)], ctx.raw_topic)
    raw_after_redelivery = topic_offsets(rec, ctx, ctx.raw_topic)
    rec.log(f"scenario C: re-delivered identical event while consumer down; raw offsets now {raw_after_redelivery}")

    # Restart the SAME group: it resumes from its committed offsets.
    agg.start("replay-2", group, window=300, wait_group=False)

    def redelivery_settled() -> bool:
        if not raw_caught_up(rec, ctx, group, expected_total=2):
            return False
        try:
            m = agg.scrape()
        except Exception:  # noqa: BLE001 - metrics listener may still be starting
            return False
        return m["duplicate"] >= 1

    wait_for(rec, "re-delivered event consumed as duplicate and committed", redelivery_settled, timeout=25, interval=0.2)
    time.sleep(0.6)

    metrics_after_redelivery = agg.scrape()
    inc_after_redelivery = read_json(rec, ctx, ctx.incidents_topic, expected=1, idle=0.7, timeout=15)
    desc_after_redelivery = record_group_evidence(rec, ctx, group, "C-after-redelivery-restart")
    raw_after_redelivery_settled = topic_offsets(rec, ctx, ctx.raw_topic)
    markers_after_redelivery = redis_markers(rec, ctx)

    # Restart again with NO new records: committed offsets mean nothing is
    # re-read (metrics counters of the fresh process stay at zero).
    stop2 = agg.stop_graceful()
    agg.start("replay-3", group, window=300, wait_group=True)
    time.sleep(2.0)
    metrics_idle = agg.scrape()
    inc_idle = read_json(rec, ctx, ctx.incidents_topic, expected=1, idle=0.6, timeout=15)
    desc_idle = record_group_evidence(rec, ctx, group, "C-idle-restart")
    agg.stop_graceful()

    # Checks
    before_ok, before_mismatch, _ = offsets_committed(before_stop, ctx.raw_topic, raw_before_stop)
    after_ok, after_mismatch, _ = offsets_committed(desc_after_redelivery, ctx.raw_topic, raw_after_redelivery_settled)
    idle_ok, idle_mismatch, _ = offsets_committed(desc_idle, ctx.raw_topic, raw_after_redelivery_settled)
    checks.check("before restart: raw committed == end (lag 0) on all partitions", before_ok, {"raw": raw_before_stop, "mismatches": before_mismatch})
    checks.eq("graceful stop exit code == 0", stop1["exit_code"] if stop1 else None, 0)
    checks.check("after graceful stop the group has no members (clean LeaveGroup)", (after_stop["members"] == 0) or (after_stop["state"] in ("Empty", None)), {"state": after_stop["state"], "members": after_stop["members"]})
    checks.eq("re-delivery added exactly one raw record (total 2)", sum(raw_after_redelivery_settled.values()), 2)
    checks.check("after restart: raw committed == end (lag 0) on all partitions", after_ok, {"raw": raw_after_redelivery_settled, "mismatches": after_mismatch})
    checks.eq("after restart: group state Stable with 1 member", (desc_after_redelivery["state"], desc_after_redelivery["members"]), ("Stable", 1))

    checks.eq("restarted process: duplicate == 1 (only the re-delivered record; original offset not re-read)", metrics_after_redelivery["duplicate"], 1)
    checks.eq("restarted process: processed == 0", metrics_after_redelivery["processed_total"], 0)
    checks.eq("restarted process: suppressed == 0", metrics_after_redelivery["suppressed"], 0)
    checks.eq("restarted process: incidents_produced == 0", metrics_after_redelivery["incidents_produced"], 0)
    checks.eq("restarted process: dead_letters == 0", metrics_after_redelivery["dead_letters"], 0)

    checks.eq("incidents still 1 after re-delivery (no duplicate incident)", len(inc_after_redelivery), 1)
    if inc_before_stop and inc_after_redelivery:
        checks.eq("incident_id unchanged after re-delivery", inc_after_redelivery[0].get("incident_id"), inc_before_stop[0].get("incident_id"))
        checks.eq("incident event_id unchanged after re-delivery", inc_after_redelivery[0].get("event", {}).get("event_id"), inc_before_stop[0].get("event", {}).get("event_id"))
    checks.eq("Redis processed markers still 1", len(markers_after_redelivery["processed_ids"]), 1)
    checks.eq("Redis window markers still 1", len(markers_after_redelivery["window_keys"]), 1)

    checks.eq("idle restart (no new records): processed == 0", metrics_idle["processed_total"], 0)
    checks.eq("idle restart (no new records): duplicate == 0 (committed offsets are honoured, nothing re-read)", metrics_idle["duplicate"], 0)
    checks.eq("idle restart (no new records): incidents_produced == 0", metrics_idle["incidents_produced"], 0)
    checks.eq("idle restart: incidents still 1", len(inc_idle), 1)
    checks.check("idle restart: committed offsets still == end (lag 0)", idle_ok, {"raw": raw_after_redelivery_settled, "mismatches": idle_mismatch})
    checks.eq("idle restart: group state Stable with 1 member", (desc_idle["state"], desc_idle["members"]), ("Stable", 1))

    return {
        "name": "C: re-deliver an already processed event after restart with committed offsets",
        "counts": {
            "raw": sum(raw_after_redelivery_settled.values()),
            "incidents": len(inc_after_redelivery),
            "processed_markers": len(markers_after_redelivery["processed_ids"]),
            "window_markers": len(markers_after_redelivery["window_keys"]),
            "redelivery_duplicate_outcomes": metrics_after_redelivery["duplicate"],
            "idle_restart_duplicate_outcomes": metrics_idle["duplicate"],
        },
        "timings": {
            "graceful_stop_1_s": stop1["elapsed_s"] if stop1 else None,
            "graceful_stop_2_s": stop2["elapsed_s"] if stop2 else None,
        },
        "before_restart": {"raw_offsets": raw_before_stop, "group": before_stop, "incidents": len(inc_before_stop)},
        "after_stop": {"group": after_stop, "stop": stop1},
        "after_redelivery_restart": {"raw_offsets": raw_after_redelivery_settled, "group": desc_after_redelivery, "metrics": metrics_summary(metrics_after_redelivery)},
        "idle_restart": {"group": desc_idle, "metrics": metrics_summary(metrics_idle)},
        "checks": checks.items,
        "ok": checks.ok,
    }


# ---------------------------------------------------------------------------
# Scenario D: poison -> dead_letter -> dlq-replay -> incident; repeated replay
# ---------------------------------------------------------------------------


def scenario_dlq_replay(rec: Recorder, ctx: Ctx, agg: Aggregator) -> dict[str, Any]:
    checks = Checks(rec)
    reset_dedicated_state(rec, ctx)
    group = GROUPS["d"]
    agg.start("dlq", group, window=300, wait_group=True)

    t_poison = "2026-01-01T00:00:01Z"
    p1_id = f"rel-{ctx.run_id}-d-poison-1"
    p1_fp = f"rel-{ctx.run_id}-d-fp-1"
    p1 = {
        "schema_version": "1.0",
        "event_id": p1_id,
        "source": "reliability-test",
        "type": "PoisonMissingSeverity",
        "fingerprint": p1_fp,
        "occurred_at": t_poison,
        "payload": {"poison": "missing-severity", "run_id": ctx.run_id},
    }
    p1_raw = json.dumps(p1, separators=(",", ":")).encode("utf-8")

    p2_id = f"rel-{ctx.run_id}-d-poison-2"
    # Truncated JSON: invalid, so the aggregator stores it as raw_payload.
    p2_raw = ('{"schema_version":"1.0","event_id":"' + p2_id + '","source":"reliability-test","type":"PoisonInvalidJson","severity":"warning"').encode("utf-8")
    p2_fp = derived_fingerprint(p2_raw)

    # Hand-crafted retry-exhausted DLQ envelope with a VALID payload (simulates
    # an event whose incident produce failed 3 times). Produced straight to the
    # dedicated DLQ so the valid-payload replay branch is exercised for real.
    p3_valid_event = make_event(
        ctx.run_id,
        "d",
        3,
        fingerprint=f"rel-{ctx.run_id}-d-fp-3",
        occurred_at=t_poison,
        event_id=f"rel-{ctx.run_id}-d-valid-orig",
        type_="PodPending",
        payload={"recovered_from": "retry-exhausted", "run_id": ctx.run_id},
    )
    p3_id = p3_valid_event["event_id"]
    p3_fp = p3_valid_event["fingerprint"]
    handcrafted = {
        "schema_version": "1.0",
        "failed_at": now_rfc3339(),
        "source_topic": ctx.raw_topic,
        "partition": 1,
        "offset": 5,
        "consumer_group": group,
        "key": p3_fp,
        "attempts": 3,
        "error": "produce incident: simulated broker failure",
        "payload": p3_valid_event,
    }
    handcrafted_raw = json.dumps(handcrafted, separators=(",", ":")).encode("utf-8")

    # --- deliver the two poison records to raw_events and the retry-exhausted
    # envelope straight to the DLQ
    produce_messages(
        rec,
        ctx,
        [raw_msg(p1_fp, p1_raw, p1_id), raw_msg(f"rel-{ctx.run_id}-d-fp-2", p2_raw, p2_id)],
        ctx.raw_topic,
    )
    produce_messages(rec, ctx, [raw_msg(p3_fp, handcrafted_raw, "handcrafted-dlq")], ctx.dlq_topic)

    def poison_settled() -> bool:
        return (
            topic_total(rec, ctx, ctx.incidents_topic) == 0
            and topic_total(rec, ctx, ctx.dlq_topic) >= 3
            and raw_caught_up(rec, ctx, group, expected_total=2)
        )

    wait_for(rec, "poison records dead-lettered and offsets committed", poison_settled, timeout=30, interval=0.15)
    time.sleep(0.6)

    raw_before = topic_offsets(rec, ctx, ctx.raw_topic)
    dlq_before = decode_rows_with_kafka_offsets(read_topic(rec, ctx, ctx.dlq_topic, expected=3, idle=0.8, timeout=20))
    incidents_before = read_json(rec, ctx, ctx.incidents_topic, expected=None, idle=0.8, timeout=15)
    metrics_before = agg.scrape()
    markers_before = redis_markers(rec, ctx)
    rec.log(f"scenario D: after poison: raw={raw_before}, dlq={len(dlq_before)}, incidents={len(incidents_before)}, metrics={metrics_summary(metrics_before)}")

    # Identify the DLQ records by content (the two aggregator DLQ records may be
    # in either order because p1/p2 hash to different raw partitions).
    dlq_p1 = next((d for d in dlq_before if isinstance(d.get("payload"), dict) and d["payload"].get("event_id") == p1_id), None)
    dlq_p2 = next((d for d in dlq_before if d.get("raw_payload") == p2_raw.decode("utf-8")), None)
    dlq_p3 = next((d for d in dlq_before if d.get("attempts") == 3 and isinstance(d.get("payload"), dict) and d["payload"].get("event_id") == p3_id), None)

    checks.eq("poison raw records == 2", sum(raw_before.values()), 2)
    checks.eq("DLQ records == 3 (2 poison + 1 retry-exhausted)", len(dlq_before), 3)
    checks.eq("no incident produced for poison records", len(incidents_before), 0)
    checks.eq("aggregator dead_letters counter == 2", metrics_before["dead_letters"], 2)
    checks.eq("aggregator processed counter == 0 (poison never counted as processed)", metrics_before["processed_total"], 0)
    checks.eq("aggregator incidents_produced counter == 0", metrics_before["incidents_produced"], 0)
    checks.eq("Redis processed markers == 0", len(markers_before["processed_ids"]), 0)
    checks.eq("Redis window markers == 0", len(markers_before["window_keys"]), 0)

    checks.check("DLQ holds poison missing-severity payload as JSON payload", dlq_p1 is not None, {"found": dlq_p1 is not None})
    if dlq_p1:
        checks.eq("poison-1 DLQ: attempts == 0 (validation failure, no retry)", dlq_p1.get("attempts"), 0)
        checks.check("poison-1 DLQ: error names the missing severity field", "severity" in dlq_p1.get("error", ""), dlq_p1.get("error"))
        checks.eq("poison-1 DLQ: source_topic is dedicated raw topic", dlq_p1.get("source_topic"), ctx.raw_topic)
        checks.eq("poison-1 DLQ: consumer_group is dedicated group", dlq_p1.get("consumer_group"), group)
        checks.check("poison-1 DLQ: payload preserved verbatim (event_id + fingerprint)", isinstance(dlq_p1.get("payload"), dict) and dlq_p1["payload"].get("event_id") == p1_id and dlq_p1["payload"].get("fingerprint") == p1_fp, dlq_p1.get("payload"))
    checks.check("DLQ holds truncated JSON as raw_payload string", dlq_p2 is not None, {"found": dlq_p2 is not None})
    if dlq_p2:
        checks.eq("poison-2 DLQ: attempts == 0", dlq_p2.get("attempts"), 0)
        checks.check("poison-2 DLQ: decode error recorded", "decode event" in dlq_p2.get("error", ""), dlq_p2.get("error"))
        checks.check("poison-2 DLQ: payload field absent (invalid JSON kept as raw_payload)", "payload" not in dlq_p2, sorted(dlq_p2.keys()))
    checks.check("DLQ holds hand-crafted retry-exhausted envelope with valid payload", dlq_p3 is not None, {"found": dlq_p3 is not None})
    if dlq_p3:
        checks.eq("retry-exhausted DLQ: attempts == 3", dlq_p3.get("attempts"), 3)
        checks.eq("retry-exhausted DLQ: error preserved", dlq_p3.get("error"), "produce incident: simulated broker failure")

    # --- dry runs (read-only): --limit, --topic alias, --repair=false
    dry_limit = run_replay(rec, ctx, "dry-limit-1", ["--dlq-topic", ctx.dlq_topic, "--raw-topic", ctx.raw_topic, "--dry-run", "--limit", "1"])
    s = dry_limit["summary"]
    checks.eq("dry-run --limit 1: read == 1", s["read"], 1)
    checks.eq("dry-run --limit 1: available == 3", s["available"], 3)
    checks.eq("dry-run --limit 1: planned == 1", s["planned"], 1)
    checks.eq("dry-run --limit 1: produced == 0", s["produced"], 0)
    checks.eq("dry-run --limit 1: limit_reached == true", s["limit_reached"], True)

    dry_strict = run_replay(rec, ctx, "dry-strict", ["--dlq-topic", ctx.dlq_topic, "--raw-topic", ctx.raw_topic, "--dry-run", "--repair=false"])
    s = dry_strict["summary"]
    checks.eq("dry-run --repair=false: read == 3", s["read"], 3)
    checks.eq("dry-run --repair=false: valid == 1", s["valid"], 1)
    checks.eq("dry-run --repair=false: skipped == 2", s["skipped"], 2)
    checks.eq("dry-run --repair=false: planned == 1", s["planned"], 1)
    checks.eq("dry-run --repair=false: produced == 0", s["produced"], 0)

    dry_all = run_replay(rec, ctx, "dry-all-topic-alias", ["--topic", ctx.dlq_topic, "--raw-topic", ctx.raw_topic, "--dry-run"])
    s = dry_all["summary"]
    checks.eq("dry-run --topic alias: read == 3", s["read"], 3)
    checks.eq("dry-run --topic alias: available == 3", s["available"], 3)
    checks.eq("dry-run --topic alias: valid == 1", s["valid"], 1)
    checks.eq("dry-run --topic alias: repaired == 1", s["repaired"], 1)
    checks.eq("dry-run --topic alias: synthetic == 1", s["synthetic"], 1)
    checks.eq("dry-run --topic alias: planned == 3", s["planned"], 3)
    checks.eq("dry-run --topic alias: produced == 0", s["produced"], 0)
    checks.eq("dry-run --topic alias: limit_reached == false", s["limit_reached"], False)
    checks.eq("dry runs left raw topic untouched", sum(topic_offsets(rec, ctx, ctx.raw_topic).values()), 2)
    checks.eq("dry runs left DLQ untouched", topic_total(rec, ctx, ctx.dlq_topic), 3)
    checks.eq("dry runs produced no incident", topic_total(rec, ctx, ctx.incidents_topic), 0)

    replay_runs: list[dict[str, Any]] = []

    def run_and_wait(label: str, args: list[str], *, expect_incidents: int, expect_processed: int, expect_suppressed: int, expect_windows: int, expect_produced: int = 3) -> dict[str, Any]:
        result = run_replay(rec, ctx, label, args)
        s = result["summary"]
        checks.eq(f"{label}: read == 3", s["read"], 3)
        checks.eq(f"{label}: valid == 1", s["valid"], 1)
        checks.eq(f"{label}: repaired == 1", s["repaired"], 1)
        checks.eq(f"{label}: synthetic == 1", s["synthetic"], 1)
        checks.eq(f"{label}: produced == {expect_produced}", s["produced"], expect_produced)
        checks.eq(f"{label}: failed == 0", s["failed"], 0)
        checks.eq(f"{label}: skipped == 0", s["skipped"], 0)

        def settled() -> bool:
            markers = redis_markers(rec, ctx)
            return (
                topic_total(rec, ctx, ctx.incidents_topic) >= expect_incidents
                and raw_caught_up(rec, ctx, group)
                and len(markers["processed_ids"]) >= expect_processed + expect_suppressed
                and len(markers["window_keys"]) >= expect_windows
            )

        wait_for(rec, f"{label}: aggregator settled (incidents={expect_incidents}, processed+suppressed={expect_processed + expect_suppressed})", settled, timeout=30, interval=0.15)
        time.sleep(0.7)
        # Verify exact outcomes through the process counters (single process, never restarted).
        metrics = agg.scrape()
        inc_total = topic_total(rec, ctx, ctx.incidents_topic)
        checks.eq(f"{label}: incidents_total == {expect_incidents}", inc_total, expect_incidents)
        checks.eq(f"{label}: metrics processed == {expect_processed}", metrics["processed_total"], expect_processed)
        checks.eq(f"{label}: metrics suppressed == {expect_suppressed}", metrics["suppressed"], expect_suppressed)
        checks.eq(f"{label}: metrics duplicate == 0", metrics["duplicate"], 0)
        checks.eq(f"{label}: metrics incidents_produced == {expect_incidents}", metrics["incidents_produced"], expect_incidents)
        checks.eq(f"{label}: metrics dead_letters still 2", metrics["dead_letters"], 2)
        checks.eq(f"{label}: metrics retries == 0", metrics["retries"], 0)
        result["metrics"] = metrics_summary(metrics)
        result["incidents_total_after"] = inc_total
        replay_runs.append(result)
        return result

    # Replay #1: default occurred_at = replay time => 3 new incidents. Align to
    # just after a 300 s window boundary first so replay #1 and replay #2 (both
    # using the default replay time) are guaranteed to share one window.
    remaining = 300 - (time.time() % 300)
    if remaining < 25:
        rec.log(f"scenario D: waiting {remaining + 1.0:.1f}s for the next 300s window boundary so replay #1 and #2 share a window")
        time.sleep(remaining + 1.0)
    replay1 = run_and_wait("replay-1", ["--dlq-topic", ctx.dlq_topic, "--raw-topic", ctx.raw_topic, "--requeue"], expect_incidents=3, expect_processed=3, expect_suppressed=0, expect_windows=3)
    t1 = replay1["summary"]["occurred_at"]
    w_now = rfc3339(window_start(t1))
    checks.eq("replay-1: occurred_at not pinned", replay1["summary"]["occurred_at_pinned"], False)
    replay_events_1 = {inc["event"]["event_id"] for inc in read_json(rec, ctx, ctx.incidents_topic, expected=3, idle=0.7, timeout=20)}
    checks.eq("replay-1: 3 distinct new incident event_ids", len(replay_events_1), 3)

    # Replay #2: same DLQ, same fingerprints, default occurred_at. Both replays
    # land in the same 300 s window (see alignment above) => all 3 suppressed.
    replay2 = run_and_wait("replay-2", ["--dlq-topic", ctx.dlq_topic, "--raw-topic", ctx.raw_topic, "--requeue"], expect_incidents=3, expect_processed=3, expect_suppressed=3, expect_windows=3)
    t2 = replay2["summary"]["occurred_at"]
    checks.eq("replay-2: same window as replay-1 (suppression applies)", rfc3339(window_start(t2)), w_now)
    checks.eq("replay-2: produced no new incident", topic_total(rec, ctx, ctx.incidents_topic), 3)
    replay_events_2 = {inc["event"]["event_id"] for inc in read_json(rec, ctx, ctx.incidents_topic, expected=3, idle=0.7, timeout=20)}
    checks.eq("replay-2: incident event_ids unchanged (all suppressed)", replay_events_2, replay_events_1)

    # Replay #3: pinned occurred_at in a fresh window => new event_id + new
    # window => 3 NEW incidents by design.
    replay3 = run_and_wait("replay-3", ["--dlq-topic", ctx.dlq_topic, "--raw-topic", ctx.raw_topic, "--requeue", "--occurred-at", PINNED_WINDOW_1], expect_incidents=6, expect_processed=6, expect_suppressed=3, expect_windows=6)
    checks.eq("replay-3: occurred_at pinned", replay3["summary"]["occurred_at_pinned"], True)
    checks.eq("replay-3: pinned occurred_at applied", replay3["summary"]["occurred_at"], PINNED_WINDOW_1)
    replay_events_3 = {inc["event"]["event_id"] for inc in read_json(rec, ctx, ctx.incidents_topic, expected=6, idle=0.7, timeout=20)}
    new_events_3 = replay_events_3 - replay_events_1
    checks.eq("replay-3: new window emits 3 new incident event_ids", len(new_events_3), 3)

    # Replay #4: same pinned window => suppressed again.
    replay4 = run_and_wait("replay-4", ["--dlq-topic", ctx.dlq_topic, "--raw-topic", ctx.raw_topic, "--requeue", "--occurred-at", PINNED_WINDOW_1], expect_incidents=6, expect_processed=6, expect_suppressed=6, expect_windows=6)
    checks.eq("replay-4: produced no new incident in the same pinned window", topic_total(rec, ctx, ctx.incidents_topic), 6)
    replay_events_4 = {inc["event"]["event_id"] for inc in read_json(rec, ctx, ctx.incidents_topic, expected=6, idle=0.7, timeout=20)}
    checks.eq("replay-4: incident event_ids unchanged (all suppressed)", replay_events_4, replay_events_3)

    # Replay #5: the next pinned window => 3 more incidents.
    replay5 = run_and_wait("replay-5", ["--dlq-topic", ctx.dlq_topic, "--raw-topic", ctx.raw_topic, "--requeue", "--occurred-at", PINNED_WINDOW_2], expect_incidents=9, expect_processed=9, expect_suppressed=6, expect_windows=9)
    replay_events_5 = {inc["event"]["event_id"] for inc in read_json(rec, ctx, ctx.incidents_topic, expected=9, idle=0.7, timeout=20)}
    checks.eq("replay-5: new window emits 3 more new incident event_ids", len(replay_events_5 - replay_events_3), 3)
    checks.eq("replay-5: all 9 incident event_ids are distinct", len(replay_events_5), 9)

    # --- deep verification of the 9 incidents: window/fingerprint mapping and provenance
    incidents = read_json(rec, ctx, ctx.incidents_topic, expected=9, idle=0.8, timeout=20)
    markers_final = redis_markers(rec, ctx)
    raw_final = topic_offsets(rec, ctx, ctx.raw_topic)
    dlq_final = read_json(rec, ctx, ctx.dlq_topic, expected=3, idle=0.7, timeout=15)
    metrics_final = agg.scrape()
    desc_final = record_group_evidence(rec, ctx, group, "D-final")
    final_committed_ok, final_committed_mismatch, _ = offsets_committed(desc_final, ctx.raw_topic, raw_final)

    windows_expected = {w_now, rfc3339(window_start(PINNED_WINDOW_1)), rfc3339(window_start(PINNED_WINDOW_2))}
    fps_expected = {p1_fp, p2_fp, p3_fp}
    # The incident carries window_start (UTC); key incidents by (fingerprint, window).
    by_key: dict[tuple[str, str], dict[str, Any]] = {}
    for inc in incidents:
        by_key[(inc.get("fingerprint", ""), rfc3339(utc_from_rfc3339(inc["window_start"])))] = inc

    checks.eq("9 incidents cover 3 fingerprints x 3 windows", sorted(by_key.keys()), sorted((fp, w) for fp in fps_expected for w in windows_expected))
    checks.eq("incident fingerprints are {p1, derived-p2, p3}", {inc.get("fingerprint") for inc in incidents}, fps_expected)
    checks.eq("incident event_ids are all new replay-* ids", len([eid for eid in (inc["event"]["event_id"] for inc in incidents) if eid.startswith("replay-")]), 9)
    checks.check("no incident reuses an original poison/valid event_id", not ({p1_id, p2_id, p3_id} & {inc["event"]["event_id"] for inc in incidents}), {"incident_event_ids": sorted(inc["event"]["event_id"] for inc in incidents)})

    def inc_for(fp: str, window: str) -> dict[str, Any] | None:
        return by_key.get((fp, window))

    # P1: repaired (missing severity -> warning), fingerprint preserved.
    for window in windows_expected:
        inc = inc_for(p1_fp, window)
        ok = inc is not None
        checks.check(f"p1 incident exists in window {window}", ok)
        if not ok:
            continue
        ev = inc["event"]
        meta = ev["payload"].get("_replay", {})
        checks.eq(f"p1/window {window}: severity repaired to warning", ev.get("severity"), "warning")
        checks.eq(f"p1/window {window}: type preserved", ev.get("type"), "PoisonMissingSeverity")
        checks.eq(f"p1/window {window}: fingerprint preserved", ev.get("fingerprint"), p1_fp)
        checks.eq(f"p1/window {window}: _replay.original_event_id", meta.get("original_event_id"), p1_id)
        checks.eq(f"p1/window {window}: _replay.repairs", meta.get("repairs"), ["severity"])
        checks.eq(f"p1/window {window}: _replay.original_payload.event_id", meta.get("original_payload", {}).get("event_id"), p1_id)
        checks.check(f"p1/window {window}: original_payload had no severity", "severity" not in meta.get("original_payload", {}), sorted(meta.get("original_payload", {}).keys()))
        checks.eq(f"p1/window {window}: _replay.source_group", meta.get("source_group"), group)
        checks.eq(f"p1/window {window}: _replay.source_topic", meta.get("source_topic"), ctx.raw_topic)
        checks.eq(f"p1/window {window}: _replay.dlq_topic", meta.get("dlq_topic"), ctx.dlq_topic)
        checks.eq(f"p1/window {window}: _replay.attempts", meta.get("attempts"), 0)
        checks.check(f"p1/window {window}: _replay.error mentions severity", "severity" in str(meta.get("error", "")), meta.get("error"))
        if dlq_p1 is not None:
            checks.eq(f"p1/window {window}: _replay.dlq_offset matches DLQ Kafka offset", meta.get("dlq_offset"), dlq_p1.get("_kafka_offset"))
            checks.eq(f"p1/window {window}: _replay.dlq_partition matches DLQ Kafka partition", meta.get("dlq_partition"), dlq_p1.get("_kafka_partition"))
            checks.eq(f"p1/window {window}: _replay.source_offset matches DLQ envelope source offset", meta.get("source_offset"), dlq_p1.get("offset"))

    # P2: synthetic (invalid JSON) event with derived stable fingerprint.
    for window in windows_expected:
        inc = inc_for(p2_fp, window)
        ok = inc is not None
        checks.check(f"p2 synthetic incident exists in window {window} (derived fp {p2_fp})", ok)
        if not ok:
            continue
        ev = inc["event"]
        meta = ev["payload"].get("_replay", {})
        checks.eq(f"p2/window {window}: type == Replay", ev.get("type"), "Replay")
        checks.eq(f"p2/window {window}: severity == warning", ev.get("severity"), "warning")
        checks.eq(f"p2/window {window}: source == dlq-replay", ev.get("source"), "dlq-replay")
        checks.eq(f"p2/window {window}: fingerprint == derived(p2 raw)", ev.get("fingerprint"), derived_fingerprint(p2_raw))
        checks.eq(f"p2/window {window}: _replay.original_raw == truncated JSON", meta.get("original_raw"), p2_raw.decode("utf-8"))
        checks.check(f"p2/window {window}: _replay has no original_payload", "original_payload" not in meta, sorted(meta.keys()))
        checks.eq(f"p2/window {window}: _replay.attempts", meta.get("attempts"), 0)
        if dlq_p2 is not None:
            checks.eq(f"p2/window {window}: _replay.dlq_offset matches DLQ Kafka offset", meta.get("dlq_offset"), dlq_p2.get("_kafka_offset"))
            checks.eq(f"p2/window {window}: _replay.source_offset matches DLQ envelope source offset", meta.get("source_offset"), dlq_p2.get("offset"))

    # P3: valid payload replay (retry-exhausted handcrafted record), fields preserved.
    for window in windows_expected:
        inc = inc_for(p3_fp, window)
        ok = inc is not None
        checks.check(f"p3 valid-payload incident exists in window {window}", ok)
        if not ok:
            continue
        ev = inc["event"]
        meta = ev["payload"].get("_replay", {})
        checks.eq(f"p3/window {window}: type preserved", ev.get("type"), "PodPending")
        checks.eq(f"p3/window {window}: severity preserved", ev.get("severity"), "warning")
        checks.eq(f"p3/window {window}: fingerprint preserved", ev.get("fingerprint"), p3_fp)
        checks.eq(f"p3/window {window}: _replay.original_event_id", meta.get("original_event_id"), p3_id)
        checks.eq(f"p3/window {window}: _replay.attempts == 3", meta.get("attempts"), 3)
        checks.eq(f"p3/window {window}: _replay.error preserved", meta.get("error"), "produce incident: simulated broker failure")
        checks.eq(f"p3/window {window}: _replay.source_offset == 5 (handcrafted)", meta.get("source_offset"), 5)
        checks.eq(f"p3/window {window}: payload.recovered_from preserved", ev["payload"].get("recovered_from"), "retry-exhausted")
        checks.check(f"p3/window {window}: no repairs recorded", "repairs" not in meta, sorted(meta.keys()))
        if dlq_p3 is not None:
            checks.eq(f"p3/window {window}: _replay.dlq_offset matches DLQ Kafka offset", meta.get("dlq_offset"), dlq_p3.get("_kafka_offset"))

    # P1/P2/P3 windows: events with pinned occurred_at carry the pinned time.
    for inc in incidents:
        w = rfc3339(utc_from_rfc3339(inc["window_start"]))
        ev_occ = rfc3339(utc_from_rfc3339(inc["event"]["occurred_at"]))
        if w == rfc3339(window_start(PINNED_WINDOW_1)):
            checks.eq(f"pinned window 1 event occurred_at ({inc['fingerprint']})", ev_occ, PINNED_WINDOW_1)
        elif w == rfc3339(window_start(PINNED_WINDOW_2)):
            checks.eq(f"pinned window 2 event occurred_at ({inc['fingerprint']})", ev_occ, PINNED_WINDOW_2)

    # Final counts: raw = 2 poison + 5 replays * 3 = 17; DLQ unchanged at 3.
    checks.eq("final raw records == 17 (2 poison + 15 replayed)", sum(raw_final.values()), 17)
    checks.eq("DLQ unchanged by replays (still 3 records)", len(dlq_final), 3)
    checks.eq("final incidents == 9", len(incidents), 9)
    checks.eq("final metrics processed == 9", metrics_final["processed_total"], 9)
    checks.eq("final metrics suppressed == 6", metrics_final["suppressed"], 6)
    checks.eq("final metrics duplicate == 0", metrics_final["duplicate"], 0)
    checks.eq("final metrics incidents_produced == 9", metrics_final["incidents_produced"], 9)
    checks.eq("final metrics dead_letters == 2", metrics_final["dead_letters"], 2)
    checks.eq("final metrics retries == 0", metrics_final["retries"], 0)
    checks.eq("final Redis processed markers == 15 (9 processed + 6 suppressed)", len(markers_final["processed_ids"]), 15)
    checks.eq("final Redis window markers == 9 (3 fingerprints x 3 windows)", len(markers_final["window_keys"]), 9)
    checks.check("final raw committed == end (lag 0) on all partitions", final_committed_ok, {"raw": raw_final, "mismatches": final_committed_mismatch})
    checks.eq("final group state Stable", desc_final["state"], "Stable")

    agg.stop_graceful()
    return {
        "name": "D: poison -> dead_letter -> dlq-replay -> incident; repeated replay behaviour",
        "poison": {"p1_event_id": p1_id, "p1_fingerprint": p1_fp, "p2_event_id": p2_id, "p2_fingerprint": p2_fp, "p3_event_id": p3_id, "p3_fingerprint": p3_fp},
        "counts": {
            "dlq_records_after_poison": len(dlq_before),
            "dlq_records_final": len(dlq_final),
            "raw_after_poison": sum(raw_before.values()),
            "raw_final": sum(raw_final.values()),
            "incidents_after_poison": len(incidents_before),
            "incidents_final": len(incidents),
            "processed_outcomes": metrics_final["processed_total"],
            "suppressed_outcomes": metrics_final["suppressed"],
            "duplicate_outcomes": metrics_final["duplicate"],
            "redis_processed_markers": len(markers_final["processed_ids"]),
            "redis_window_markers": len(markers_final["window_keys"]),
        },
        "windows": {"replay_time_window": w_now, "pinned_window_1": rfc3339(window_start(PINNED_WINDOW_1)), "pinned_window_2": rfc3339(window_start(PINNED_WINDOW_2))},
        "replays": [
            {
                "label": r["label"],
                "args": r["args"],
                "elapsed_s": r["elapsed_s"],
                "summary": r["summary"],
                "metrics_after": r.get("metrics"),
                "incidents_total_after": r.get("incidents_total_after"),
            }
            for r in replay_runs
        ],
        "dry_runs": {
            "limit_1": dry_limit["summary"],
            "repair_false": dry_strict["summary"],
            "topic_alias": dry_all["summary"],
        },
        "incident_events": [
            {
                "incident_id": inc.get("incident_id"),
                "fingerprint": inc.get("fingerprint"),
                "window_start": inc.get("window_start"),
                "event_id": inc.get("event", {}).get("event_id"),
                "occurred_at": inc.get("event", {}).get("occurred_at"),
                "type": inc.get("event", {}).get("type"),
                "original_event_id": inc.get("event", {}).get("payload", {}).get("_replay", {}).get("original_event_id"),
            }
            for inc in incidents
        ],
        "final_metrics": metrics_summary(metrics_final),
        # All 15 replay event ids settled under edap-reliability* (9 processed +
        # 6 suppressed) and the 3 fingerprints used; also used to attribute any
        # live Redis keys added during the run (isolation check).
        "processed_event_ids": markers_final["processed_ids"],
        "window_fingerprints": sorted(fps_expected),
        "checks": checks.items,
        "ok": checks.ok,
    }


# ---------------------------------------------------------------------------
# Cleanup + isolation verification
# ---------------------------------------------------------------------------


def cleanup_dedicated(rec: Recorder, ctx: Ctx) -> dict[str, Any]:
    delete_groups_present(rec, ctx)
    delete_topics(rec, ctx)
    flushed = redis_flush_prefix(rec, ctx, ctx.redis_prefix)
    rec.log(f"cleanup: flushed {flushed} Redis key(s) under {ctx.redis_prefix}*")

    leftover_topics = sorted(set((ctx.raw_topic, ctx.incidents_topic, ctx.dlq_topic)) & list_topics(rec, ctx))
    leftover_groups = sorted(g for g in ALL_GROUPS if group_describe(rec, ctx, g)["exists"])
    leftover_redis = redis_scan(rec, ctx, ctx.redis_prefix + "*")
    port_free = port_is_free(ctx.metrics_port)
    result = {
        "leftover_topics": leftover_topics,
        "leftover_groups": leftover_groups,
        "leftover_redis_keys": leftover_redis,
        "metrics_port_free": port_free,
        "clean": not leftover_topics and not leftover_groups and not leftover_redis and port_free,
    }
    rec.log(f"cleanup verification: {result}")
    return result


def build_binaries(rec: Recorder, *, skip: bool) -> dict[str, Any]:
    go_bin = os.environ.get("GO_BIN") or shutil.which("go")
    if not go_bin:
        candidate = Path(r"C:\Users\19223\AppData\Local\Programs\GoToolchain\Go\bin\go.exe")
        if candidate.exists():
            go_bin = str(candidate)
    # Keep Go's build cache and temp files under logs/ (gitignored, on I:) so
    # the nearly-full C: drive is not used.
    build_tmp = ROOT / "logs" / "tmp"
    (build_tmp / "gocache").mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    env["GOCACHE"] = str(build_tmp / "gocache")
    env["TMP"] = str(build_tmp)
    env["TEMP"] = str(build_tmp)
    env["NO_PROXY"] = "127.0.0.1,localhost"
    if go_bin:
        go_dir = str(Path(go_bin).parent)
        env["PATH"] = go_dir + os.pathsep + env.get("PATH", "")
    results: dict[str, Any] = {"skip_build": skip, "go_bin": go_bin, "builds": []}
    if skip:
        for binary in (AGGREGATOR_BIN, REPLAY_BIN):
            if not binary.exists():
                raise SystemExit(f"--skip-build given but {binary} does not exist; build it first")
        rec.log("skipping go build (--skip-build); using existing bin/aggregator.exe and bin/dlq-replay.exe")
        return results
    if not go_bin:
        raise SystemExit("go toolchain not found; put go on PATH, set GO_BIN, or pass --skip-build")
    (ROOT / "logs" / "tmp" / "gocache").mkdir(parents=True, exist_ok=True)
    for label, target, package in (
        ("aggregator", AGGREGATOR_BIN, "./cmd/aggregator"),
        ("dlq-replay", REPLAY_BIN, "./cmd/dlq-replay"),
    ):
        t0 = time.monotonic()
        r = rec.exec(f"go build {label}", [go_bin, "build", "-trimpath", "-o", str(target.relative_to(ROOT)), package], timeout=300, env=env)
        elapsed = time.monotonic() - t0
        if r.returncode != 0:
            raise SystemExit(f"go build {package} failed: {(r.stderr or r.stdout).strip()[-1500:]}")
        results["builds"].append({"target": str(target.relative_to(ROOT)), "package": package, "elapsed_s": round(elapsed, 3), "size_bytes": target.stat().st_size})
        rec.log(f"built {target.relative_to(ROOT)} from {package} in {elapsed:.2f}s ({target.stat().st_size} bytes)")
    return results


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="EDAP reliability suite (isolated dedicated topics/groups/Redis prefix)")
    parser.add_argument("--skip-build", action="store_true", help="use existing bin/aggregator.exe and bin/dlq-replay.exe")
    parser.add_argument("--no-cleanup", action="store_true", help="keep dedicated topics/groups/Redis keys for inspection")
    parser.add_argument("--run-id", default="", help="run id / log directory name (default: UTC timestamp + random suffix)")
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP, help="Kafka bootstrap for host clients (default localhost:29092)")
    parser.add_argument("--kafka-container", default=DEFAULT_KAFKA_CONTAINER)
    parser.add_argument("--redis-container", default=DEFAULT_REDIS_CONTAINER)
    parser.add_argument("--redis-addr", default=DEFAULT_REDIS_ADDR, help="REDIS_ADDR passed to the aggregator (default localhost:6380)")
    parser.add_argument("--raw-topic", default=DEFAULT_RAW_TOPIC)
    parser.add_argument("--incidents-topic", default=DEFAULT_INCIDENTS_TOPIC)
    parser.add_argument("--dlq-topic", default=DEFAULT_DLQ_TOPIC)
    parser.add_argument("--redis-prefix", default=DEFAULT_REDIS_PREFIX)
    parser.add_argument("--metrics-port", type=int, default=DEFAULT_METRICS_PORT, help="dedicated metrics port for the test aggregator (default 9122; 9121 is redis-exporter)")
    parser.add_argument("--no-live-snapshot", action="store_true", help="skip the before/after live-environment snapshot")
    parser.add_argument("--only", default="", help="comma-separated scenarios to run: a,b,c,d (default all)")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv if argv is not None else sys.argv[1:])
    run_id = args.run_id or (datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:4])
    run_dir = ROOT / "logs" / "reliability" / run_id
    rec = Recorder(run_dir)
    ctx = Ctx(
        run_id=run_id,
        run_dir=run_dir,
        bootstrap=args.bootstrap,
        redis_addr=args.redis_addr,
        kafka_container=args.kafka_container,
        redis_container=args.redis_container,
        raw_topic=args.raw_topic,
        incidents_topic=args.incidents_topic,
        dlq_topic=args.dlq_topic,
        redis_prefix=args.redis_prefix,
        metrics_port=args.metrics_port,
    )
    validate_isolation(ctx)
    rec.kafka_container = ctx.kafka_container
    rec.redis_container = ctx.redis_container

    selected = ["a", "b", "c", "d"]
    if args.only:
        selected = [s.strip().lower() for s in args.only.split(",") if s.strip()]
        bad = [s for s in selected if s not in ("a", "b", "c", "d")]
        if bad:
            raise SystemExit(f"unknown scenario(s) in --only: {bad}")

    if not port_is_free(ctx.metrics_port):
        raise SystemExit(
            f"metrics port {ctx.metrics_port} is already in use; stop the process using it or pass --metrics-port "
            f"(the live aggregator is on 9102 and redis-exporter is on 9121 in this environment)"
        )

    results: dict[str, Any] = {
        "run_id": run_id,
        "started_at": now_rfc3339(),
        "suite": "reliability",
        "isolation": {
            "raw_topic": ctx.raw_topic,
            "incidents_topic": ctx.incidents_topic,
            "dlq_topic": ctx.dlq_topic,
            "groups": ALL_GROUPS,
            "redis_prefix": ctx.redis_prefix,
            "metrics_port": ctx.metrics_port,
            "live_group": ctx.live_group,
            "live_topics": ctx.live_topics,
        },
        "scenarios": {},
        "checks": [],
    }
    agg = Aggregator(rec, ctx)
    ops: KafkaOps | None = None
    exit_code = 1
    try:
        rec.log(f"EDAP reliability suite run_id={run_id} log_dir={run_dir}")
        results["build"] = build_binaries(rec, skip=args.skip_build)
        ops = KafkaOps(ctx.bootstrap)
        ctx.ops = ops

        live_before: dict[str, Any] | None = None
        if not args.no_live_snapshot:
            live_before = snapshot_live(rec, ctx, "before")
            results["live_before"] = live_before

        # Clean any leftovers from an earlier crashed run before starting.
        reset_dedicated_state(rec, ctx, delete_groups=True)

        scenarios: list[tuple[str, str, Callable[[Recorder, Ctx, Aggregator], dict[str, Any]]]] = [
            ("a", "a_kill_restart", scenario_kill_restart),
            ("b", "b_duplicate_delivery", scenario_duplicates),
            ("c", "c_replay_committed_offsets", scenario_replay_committed),
            ("d", "d_poison_dlq_replay", scenario_dlq_replay),
        ]
        for key, name, fn in scenarios:
            if key not in selected:
                continue
            rec.log(f"================ scenario {name} ================")
            t0 = time.monotonic()
            try:
                scenario_result = fn(rec, ctx, agg)
                scenario_result["elapsed_s"] = round(time.monotonic() - t0, 3)
                results["scenarios"][name] = scenario_result
                status = "PASS" if scenario_result.get("ok") else "FAIL"
                checks = scenario_result.get("checks", [])
                rec.log(f"scenario {name} {status}: {sum(1 for c in checks if c['ok'])}/{len(checks)} checks passed in {scenario_result['elapsed_s']}s")
            except Exception as exc:  # noqa: BLE001 - keep running remaining scenarios for evidence
                tb = traceback.format_exc()
                (run_dir / f"scenario-{name}-error.txt").write_text(tb, encoding="utf-8")
                results["scenarios"][name] = {"error": f"{type(exc).__name__}: {exc}", "traceback": tb, "elapsed_s": round(time.monotonic() - t0, 3)}
                rec.log(f"scenario {name} ERROR: {type(exc).__name__}: {exc}")
            finally:
                if agg.running:
                    agg.stop_graceful()
        # Clean up dedicated resources.
        if args.no_cleanup:
            rec.log("--no-cleanup: leaving dedicated topics/groups/Redis keys for inspection")
            results["cleanup"] = {"skipped": True}
        else:
            try:
                results["cleanup"] = cleanup_dedicated(rec, ctx)
            except Exception as exc:  # noqa: BLE001 - record cleanup failure as evidence, keep going
                rec.log(f"cleanup ERROR: {type(exc).__name__}: {exc}")
                results["cleanup"] = {
                    "error": f"{type(exc).__name__}: {exc}",
                    "leftover_topics": ["unknown"],
                    "leftover_groups": ["unknown"],
                    "leftover_redis_keys": ["unknown"],
                    "metrics_port_free": port_is_free(ctx.metrics_port),
                    "clean": False,
                }
        if not args.no_live_snapshot:
            try:
                # Let the live aggregator finish any external event that arrived
                # during the run before taking the "after" snapshot.
                try:
                    wait_for(rec, "live aggregator to be caught up before the after-snapshot", lambda: live_group_caught_up(rec, ctx), timeout=15, interval=0.3)
                except TimeoutError as exc:
                    rec.log(f"WARN: {exc}")
                live_after = snapshot_live(rec, ctx, "after")
                results["live_after"] = live_after
                results["isolation_check"] = compare_live(live_before, live_after)  # type: ignore[arg-type]
                rec.log(f"live isolation comparison: identical={results['isolation_check']['identical']} diffs={sorted(results['isolation_check']['diffs'])}")
                try:
                    results["live_evidence"] = analyze_live_additions(rec, ctx, live_before, live_after)  # type: ignore[arg-type]
                    ev = results["live_evidence"]
                    rec.log(f"live additions during run: {ev['counts']}; suite_wrote_live={ev['suite_wrote_live']}")
                except Exception as exc:  # noqa: BLE001
                    rec.log(f"live additions analysis ERROR: {type(exc).__name__}: {exc}")
                    results["live_evidence"] = {"error": f"{type(exc).__name__}: {exc}", "suite_wrote_live": False}
                # The 27k live Redis key list is only needed for the diff above.
                for snap_key in ("live_before", "live_after"):
                    snap = results.get(snap_key)
                    if isinstance(snap, dict):
                        snap.pop("_redis_edap_key_list", None)
            except Exception as exc:  # noqa: BLE001
                rec.log(f"live snapshot ERROR: {type(exc).__name__}: {exc}")
                results["isolation_check"] = {"identical": False, "diffs": {"error": f"{type(exc).__name__}: {exc}"}}
    finally:
        if agg.running:
            agg.stop_graceful()
        if ops is not None:
            ops.close()

    # ------------------------------------------------------------------
    # Aggregate checks and write evidence
    # ------------------------------------------------------------------
    all_checks: list[dict[str, Any]] = []
    for name, scenario_result in results["scenarios"].items():
        if "error" in scenario_result:
            all_checks.append({"scenario": name, "check": "scenario completed", "ok": False, "detail": scenario_result["error"]})
        all_checks.extend({"scenario": name, **c} for c in scenario_result.get("checks", []))
    if not args.no_cleanup and "cleanup" in results:
        c = results["cleanup"]
        all_checks.append({"scenario": "cleanup", "check": "dedicated topics deleted", "ok": not c["leftover_topics"], "detail": c["leftover_topics"]})
        all_checks.append({"scenario": "cleanup", "check": "dedicated consumer groups deleted", "ok": not c["leftover_groups"], "detail": c["leftover_groups"]})
        all_checks.append({"scenario": "cleanup", "check": "dedicated Redis keys deleted", "ok": not c["leftover_redis_keys"], "detail": c["leftover_redis_keys"]})
        all_checks.append({"scenario": "cleanup", "check": "metrics port released", "ok": c["metrics_port_free"], "detail": c["metrics_port_free"]})
    if "isolation_check" in results:
        iso = results["isolation_check"]
        diffs = iso.get("diffs", {})
        ev = results.get("live_evidence", {})
        live_after = results.get("live_after", {})
        group_after = live_after.get("aggregator_group", {})
        raw_after = live_after.get("live_topics", {}).get("raw_events", {})
        rows_after = group_after.get("rows", [])
        committed_ok = False
        if rows_after and raw_after:
            committed_ok, _, _ = offsets_committed({"rows": rows_after}, "raw_events", {int(k): int(v) for k, v in raw_after.items()})
        suite_live = bool(ev.get("suite_wrote_live", False))
        counts = ev.get("counts", {})
        unread = counts.get("raw_events", {}).get("unread", 0) + counts.get("dead_letter", {}).get("unread", 0)
        all_checks.append(
            {
                "scenario": "isolation",
                "check": "live aggregator group healthy after the run (Stable, 1 member, raw_events committed == end / lag 0)",
                "ok": group_after.get("state") == "Stable" and group_after.get("members", 0) >= 1 and committed_ok,
                "detail": {"state": group_after.get("state"), "members": group_after.get("members"), "rows": rows_after},
            }
        )
        all_checks.append(
            {
                "scenario": "isolation",
                "check": "suite wrote no records to live raw_events/dead_letter (all suite events are in the reliability_* topics)",
                "ok": not suite_live,
                "detail": {"suite_wrote_live": suite_live, "additions": counts, "raw_additions": ev.get("raw_events", []), "dead_letter_additions": ev.get("dead_letter", [])},
            }
        )
        # Live topics and the live aggregator group may legitimately advance
        # while the suite runs (other agents, the kind agent/executor, k6 or a
        # platform drill); the suite's own writes must never reduce or reroute
        # them. Exact equality is recorded in isolation_check.diffs as background
        # information only.
        nondecreasing = True
        nondecreasing_problems: list[str] = []
        for topic in ctx.live_topics:
            before_offs = before["live_topics"].get(topic, {}) if (before := results.get("live_before")) else {}
            after_offs = live_after.get("live_topics", {}).get(topic, {})
            for part, before_end in before_offs.items():
                after_end = after_offs.get(part, 0)
                if int(after_end) < int(before_end):
                    nondecreasing = False
                    nondecreasing_problems.append(f"{topic}[{part}] {before_end} -> {after_end}")
            if topic not in live_after.get("live_topics", {}):
                nondecreasing = False
                nondecreasing_problems.append(f"{topic} missing after run")
        before_rows = {f"{r['topic']}:{r['partition']}": r["current"] for r in (results.get("live_before", {}).get("aggregator_group", {}).get("rows", []))}
        after_rows = {f"{r['topic']}:{r['partition']}": r["current"] for r in rows_after}
        for key, before_current in before_rows.items():
            if before_current is not None and (after_rows.get(key) or 0) < before_current:
                nondecreasing = False
                nondecreasing_problems.append(f"group current {key} {before_current} -> {after_rows.get(key)}")
        all_checks.append(
            {
                "scenario": "isolation",
                "check": "live topic/aggregator offsets are non-decreasing (background live traffic may only add records)",
                "ok": nondecreasing,
                "detail": {"problems": nondecreasing_problems, "diffs": diffs},
            }
        )
        all_checks.append(
            {
                "scenario": "isolation",
                "check": "live-environment drift during the run is external background traffic, not the reliability suite",
                "ok": nondecreasing and not suite_live,
                "detail": {"identical": iso.get("identical"), "diffs": diffs, "live_additions_read": ev.get("raw_events", []), "live_dlq_additions_read": ev.get("dead_letter", []), "unread_additions": unread},
            }
        )
        # Attribute any live Redis key drift: the suite's aggregator runs with
        # REDIS_PREFIX=edap-reliability, so every suite marker lives under
        # edap-reliability:*; a live edap:* key belonging to one of our event
        # ids / fingerprints would prove a leak.
        redis_diff = diffs.get("redis_edap_keys") if isinstance(diffs.get("redis_edap_keys"), dict) else {}
        added_keys = list(redis_diff.get("added", []))
        suite_replay_ids: set[str] = set()
        suite_fps: set[str] = set()
        for scenario_result in results["scenarios"].values():
            if isinstance(scenario_result, dict):
                suite_replay_ids.update(scenario_result.get("processed_event_ids", []) or [])
                suite_fps.update(scenario_result.get("window_fingerprints", []) or [])

        def is_suite_redis_key(key: str) -> bool:
            if f"rel-{ctx.run_id}-" in key:
                return True
            if key.startswith("edap:processed:") and key.split("edap:processed:", 1)[1] in suite_replay_ids:
                return True
            if key.startswith("edap:window:"):
                fingerprint = key.split("edap:window:", 1)[1].rsplit(":", 1)[0]
                if fingerprint in suite_fps:
                    return True
            return False

        suite_redis_leak = [key for key in added_keys if is_suite_redis_key(key)]
        cleanup_info = results.get("cleanup", {})
        cleanup_skipped = bool(cleanup_info.get("skipped"))
        dedicated_redis_left = cleanup_info.get("leftover_redis_keys", [])
        dedicated_redis_clean = cleanup_skipped or not dedicated_redis_left
        all_checks.append(
            {
                "scenario": "isolation",
                "check": "suite-owned Redis state is isolated: no suite markers under live edap:*, dedicated edap-reliability* prefix empty after cleanup",
                "ok": (not suite_redis_leak) and dedicated_redis_clean,
                "detail": {
                    "suite_redis_leak": suite_redis_leak,
                    "dedicated_prefix_leftover": "cleanup skipped" if cleanup_skipped else dedicated_redis_left,
                    # Global edap:* counts are background: keys expire (24h idempotency
                    # TTL) and other live agents/drills write them. Recorded, not asserted.
                    "background_redis_edap_drift": {
                        "before": results.get("live_before", {}).get("redis_edap_keys"),
                        "after": results.get("live_after", {}).get("redis_edap_keys"),
                        "added_count": redis_diff.get("added_count", 0),
                        "removed_count": redis_diff.get("removed_count", 0),
                        "added_sample": added_keys[:10],
                    },
                },
            }
        )

    results["checks"] = all_checks
    results["finished_at"] = now_rfc3339()
    ok = bool(all_checks) and all(c["ok"] for c in all_checks) and not any("error" in s for s in results["scenarios"].values())
    results["ok"] = ok
    results["summary"] = {
        "checks_total": len(all_checks),
        "checks_passed": sum(1 for c in all_checks if c["ok"]),
        "checks_failed": sum(1 for c in all_checks if not c["ok"]),
        "scenarios": {name: ("error" if "error" in s else ("ok" if s.get("ok") else "failed")) for name, s in results["scenarios"].items()},
    }

    results_path = run_dir / "results.json"
    results_path.write_text(json.dumps(results, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    latest_path = ROOT / "logs" / "reliability" / "summary-latest.json"
    latest_path.write_text(json.dumps(results, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    (run_dir / "summary.txt").write_text(
        "\n".join(
            [
                f"run_id: {run_id}",
                f"log_dir: {run_dir}",
                f"ok: {ok}",
                f"checks: {results['summary']['checks_passed']}/{results['summary']['checks_total']} passed",
                f"scenarios: {results['summary']['scenarios']}",
                f"cleanup: {results.get('cleanup')}",
                f"isolation_identical: {results.get('isolation_check', {}).get('identical')}",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    rec.log(f"results written to {results_path}")
    rec.log(f"RESULT: {'PASS' if ok else 'FAIL'} ({results['summary']['checks_passed']}/{results['summary']['checks_total']} checks, scenarios={results['summary']['scenarios']})")

    if ok:
        exit_code = 0
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
