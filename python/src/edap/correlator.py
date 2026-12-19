"""Multi-alert correlator: incidents -> correlated incidents.

An alert storm for one workload arrives as several separate incidents (one per
alertname / fingerprint / aggregation window). The correlator groups those
incidents into one *correlated incident* so the agent diagnoses the underlying
problem once instead of once per alert, and so the executor approves one
remediation.

Grouping rule (deterministic, no LLM):

* **Workload key** - ``namespace + deployment`` inferred from the alert labels
  (``deployment``/``app`` labels, or the Deployment name derived from the pod
  name by stripping the ReplicaSet hash and pod suffix, e.g.
  ``pending-cpu-dbb65f567-hm7q6`` -> ``pending-cpu``). A PVC incident uses
  ``namespace + persistentvolumeclaim``. When no workload label is available the
  key falls back to ``namespace + alertname`` (or event type).
* **Window** - members are grouped if they arrive within
  ``CORRELATION_WINDOW_SECONDS`` (default 120s) of the first member. The window
  is anchored on the first member's arrival, so a storm that straddles a clock
  boundary still groups. An open group is emitted when the window elapses (or
  the next incident for the same key falls outside it), and any remaining open
  groups are flushed on graceful shutdown / ``--max-seconds``.

The correlated incident keeps the base incident fields (``incident_id``,
``type``, ``severity``, ``fingerprint``, window/first/last seen, ``event_count``,
``event``) and adds an additive ``correlation`` object with the member incident
ids, alertnames, types, max severity, workload, member summaries and the
grouping strategy. ``type`` is the dominant member type, ``severity`` the
maximum member severity, ``event_count`` the sum of member event counts, and
``event`` is a merged event (the first member's event with all member alerts in
``payload.correlated_alerts``). ``source`` is ``correlator``.

Run:

    python -m edap.correlator
    python -m edap.correlator --max-seconds 140   # bounded run for an eval

Environment: KAFKA_BOOTSTRAP, INCIDENTS_TOPIC (default ``incidents``),
CORRELATED_INCIDENTS_TOPIC (default ``correlated_incidents``),
CORRELATOR_GROUP_ID (default ``correlator``), CORRELATION_WINDOW_SECONDS
(default 120), CORRELATOR_AUTO_OFFSET_RESET (default ``latest``).

Semantics: at-least-once. Input offsets are committed only after every earlier
offset on that partition has been emitted (groups are flushed in order), so a
crash can re-deliver incidents and produce a duplicate correlated incident with
the same deterministic ``incident_id`` (uuid5 of group key + first member
incident id) for downstream dedupe. The in-memory window is single-instance:
run one correlator per group (or accept that a key's members may be split
across partitions/instances).
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import re
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

logger = logging.getLogger("edap.correlator")

SCHEMA_VERSION = "1.0"
DEFAULT_INPUT_TOPIC = "incidents"
DEFAULT_OUTPUT_TOPIC = "correlated_incidents"
DEFAULT_GROUP_ID = "correlator"
DEFAULT_WINDOW_SECONDS = 120.0
DEFAULT_AUTO_OFFSET_RESET = "latest"

SEVERITY_RANK = {"info": 0, "warning": 1, "critical": 2}

# Kubernetes ReplicaSet pod names: <deployment>-<rs-hash>-<pod-suffix>.
_POD_RS_RE = re.compile(r"^(?P<deployment>.+)-[a-z0-9]{7,10}-[a-z0-9]{5}$")
# Fallback for other pod naming schemes (e.g. <deployment>-<hash>).
_POD_HASH_RE = re.compile(r"^(?P<deployment>.+)-[a-z0-9]{5,10}$")
# Labels that can carry the owning Deployment/Service name directly.
_DEPLOYMENT_LABELS = (
    "deployment",
    "deployment_name",
    "app.kubernetes.io/name",
    "k8s_deployment",
)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_ts(value: Any) -> datetime | None:
    if not value:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    try:
        text = str(value).strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        parsed = datetime.fromisoformat(text)
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return None


def severity_rank(value: Any) -> int:
    return SEVERITY_RANK.get(str(value or "").strip().lower(), -1)


def max_severity(values: list[Any]) -> str:
    best = "info"
    best_rank = -1
    for value in values:
        rank = severity_rank(value)
        if rank > best_rank:
            best = str(value).strip().lower() or "info"
            best_rank = rank
    return best if best_rank >= 0 else "info"


def infer_deployment_from_pod(pod: str) -> str:
    """Derive the owning Deployment name from a pod name.

    ``pending-cpu-dbb65f567-hm7q6`` -> ``pending-cpu``. A plain pod name with
    no ReplicaSet hash (e.g. ``pending-cpu``) is returned unchanged.
    """
    name = str(pod or "").strip()
    if not name:
        return ""
    for pattern in (_POD_RS_RE, _POD_HASH_RE):
        match = pattern.match(name)
        if match:
            candidate = match.group("deployment").strip("-")
            if candidate:
                return candidate
    return name


def _event_of(incident: dict[str, Any]) -> dict[str, Any]:
    event = incident.get("event")
    return event if isinstance(event, dict) else {}


def _labels_of(incident: dict[str, Any]) -> dict[str, str]:
    event = _event_of(incident)
    payload = event.get("payload")
    labels: Any = None
    if isinstance(payload, dict):
        labels = payload.get("labels")
    if not isinstance(labels, dict):
        labels = incident.get("labels")
    if not isinstance(labels, dict):
        return {}
    return {str(key): str(value) for key, value in labels.items() if value is not None}


def infer_workload(incident: dict[str, Any]) -> dict[str, Any]:
    """Return the correlation workload for one incident (pure, deterministic).

    The returned ``key`` is what incidents are grouped by; ``kind`` is
    ``deployment``, ``pvc`` or ``fallback``; ``alertname`` and ``namespace`` are
    carried for fallback keys and diagnostics.
    """
    labels = _labels_of(incident)
    event = _event_of(incident)
    payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
    namespace = str(
        labels.get("namespace") or incident.get("namespace") or payload.get("namespace") or ""
    ).strip()
    pod = str(labels.get("pod") or incident.get("pod") or "").strip()
    pvc = str(labels.get("persistentvolumeclaim") or "").strip()
    deployment = ""
    for label in _DEPLOYMENT_LABELS:
        if str(labels.get(label) or "").strip():
            deployment = str(labels[label]).strip()
            break
    if not deployment and pod:
        deployment = infer_deployment_from_pod(pod)
    alertname = str(
        payload.get("alertname")
        or labels.get("alertname")
        or incident.get("alertname")
        or ""
    ).strip()
    incident_type = str(incident.get("type") or "").strip()
    ns = namespace or "unknown"
    if deployment:
        kind, target = "deployment", deployment
        key = f"{ns}/deployment/{deployment}"
    elif pvc:
        kind, target = "pvc", pvc
        key = f"{ns}/pvc/{pvc}"
    else:
        kind, target = "fallback", (alertname or incident_type or "unknown")
        key = f"{ns}/alert/{target}"
    return {
        "key": key,
        "kind": kind,
        "target": target,
        "namespace": ns,
        "deployment": deployment,
        "pod": pod,
        "pvc": pvc,
        "alertname": alertname,
        "type": incident_type,
        "labels": labels,
        "annotations": payload.get("annotations") if isinstance(payload.get("annotations"), dict) else {},
    }


def _member_summary(incident: dict[str, Any], workload: dict[str, Any]) -> dict[str, Any]:
    event = _event_of(incident)
    payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
    return {
        "incident_id": str(incident.get("incident_id", "")),
        "type": str(incident.get("type", "")),
        "alertname": str(
            payload.get("alertname")
            or workload.get("alertname")
            or incident.get("alertname")
            or ""
        ),
        "fingerprint": str(incident.get("fingerprint", "")),
        "severity": str(incident.get("severity", "info")),
        "event_count": _event_count(incident),
        "first_seen": str(incident.get("first_seen") or incident.get("window_start") or ""),
        "last_seen": str(incident.get("last_seen") or incident.get("window_end") or ""),
        "event_id": str(event.get("event_id", "")),
        "trace_id": str(incident.get("trace_id") or event.get("trace_id") or ""),
        "namespace": workload.get("namespace", "unknown"),
        "pod": workload.get("pod", ""),
        "deployment": workload.get("deployment", ""),
        "annotations": dict(workload.get("annotations") or {}),
    }


def _event_count(incident: dict[str, Any]) -> int:
    try:
        return max(1, int(incident.get("event_count") or 1))
    except (TypeError, ValueError):
        return 1


def _dominant(values: list[str]) -> str:
    counts: dict[str, int] = {}
    for value in values:
        if value:
            counts[value] = counts.get(value, 0) + 1
    if not counts:
        return ""
    # Most common; ties resolved by first appearance for determinism.
    order = {value: index for index, value in enumerate(values)}
    return max(counts, key=lambda value: (counts[value], -order[value]))


@dataclass
class _Member:
    incident: dict[str, Any]
    workload: dict[str, Any]
    topic: str
    partition: int
    offset: int
    received_at: float


@dataclass
class _OpenGroup:
    group_key: str
    workload: dict[str, Any]
    first_member_incident_id: str
    started_at: float
    members: list[_Member] = field(default_factory=list)
    offsets: set[tuple[str, int, int]] = field(default_factory=set)


class Correlator:
    """In-memory tumbling-with-first-anchor grouping state machine.

    Pure and clock-injectable so grouping, windowing, idempotent ids and
    offset-commit bookkeeping can be unit-tested without Kafka.
    """

    def __init__(
        self,
        window_seconds: float = DEFAULT_WINDOW_SECONDS,
        *,
        clock: Callable[[], float] = time.time,
        now_iso: Callable[[], str] | None = None,
    ) -> None:
        self.window_seconds = max(0.0, float(window_seconds))
        self._clock = clock
        self._now_iso = now_iso or (lambda: iso(utc_now()))
        self._open: dict[str, _OpenGroup] = {}
        # Per (topic, partition): consumed offsets not yet emitted; max consumed
        # offset; next offset to commit; last committed next offset.
        self._pending: dict[tuple[str, int], set[int]] = {}
        self._max_consumed: dict[tuple[str, int], int] = {}
        self._next_commit: dict[tuple[str, int], int] = {}
        self._last_committed: dict[tuple[str, int], int] = {}
        self.emitted_count = 0

    # -- grouping ---------------------------------------------------------
    def add(
        self,
        incident: dict[str, Any],
        *,
        topic: str = "",
        partition: int = 0,
        offset: int = 0,
        now: float | None = None,
    ) -> list[dict[str, Any]]:
        """Add one incident; return any correlated incidents emitted now.

        A group is emitted when a new incident for the same key arrives after
        the window has elapsed. `flush_due`/`flush_all` emit groups when the
        window elapses without a new member or on shutdown.
        """
        now = self._clock() if now is None else float(now)
        workload = infer_workload(incident)
        key = str(workload["key"])
        pt = (topic, int(partition))
        self._pending.setdefault(pt, set()).add(int(offset))
        self._max_consumed[pt] = max(self._max_consumed.get(pt, -1), int(offset))
        self._next_commit.setdefault(pt, int(offset))
        self._advance_commits()

        emitted: list[dict[str, Any]] = []
        group = self._open.get(key)
        if group is not None and (now - group.started_at) > self.window_seconds:
            emitted.append(self._build(group, closed_at=now))
            self._drop(group)
            group = None
        if group is None:
            group = _OpenGroup(
                group_key=key,
                workload=workload,
                first_member_incident_id=str(incident.get("incident_id", "")),
                started_at=now,
            )
            self._open[key] = group
        group.members.append(
            _Member(
                incident=incident,
                workload=workload,
                topic=topic,
                partition=int(partition),
                offset=int(offset),
                received_at=now,
            )
        )
        group.offsets.add((topic, int(partition), int(offset)))
        return emitted

    def flush_due(self, now: float | None = None) -> list[dict[str, Any]]:
        """Emit every open group whose window has elapsed."""
        now = self._clock() if now is None else float(now)
        due = [
            group
            for group in self._open.values()
            if (now - group.started_at) >= self.window_seconds
        ]
        due.sort(key=lambda group: (group.started_at, group.group_key))
        return [self._close(group, now) for group in due]

    def flush_all(self, now: float | None = None) -> list[dict[str, Any]]:
        """Emit all remaining open groups (graceful shutdown / bounded run)."""
        now = self._clock() if now is None else float(now)
        groups = sorted(self._open.values(), key=lambda group: (group.started_at, group.group_key))
        return [self._close(group, now) for group in groups]

    def _close(self, group: _OpenGroup, now: float) -> dict[str, Any]:
        emitted = self._build(group, closed_at=now)
        self._drop(group)
        return emitted

    def _drop(self, group: _OpenGroup) -> None:
        self._open.pop(group.group_key, None)
        for topic, partition, offset in group.offsets:
            pending = self._pending.get((topic, partition))
            if pending is not None:
                pending.discard(offset)
        self._advance_commits()
        self.emitted_count += 1

    def note_unparseable(self, *, topic: str, partition: int, offset: int) -> None:
        """Record a poison input offset so it can be committed without blocking."""
        pt = (topic, int(partition))
        self._pending.setdefault(pt, set())
        self._max_consumed[pt] = max(self._max_consumed.get(pt, -1), int(offset))
        self._next_commit.setdefault(pt, int(offset))
        self._advance_commits()

    def open_groups(self) -> dict[str, int]:
        return {key: len(group.members) for key, group in self._open.items()}

    # -- offset bookkeeping ----------------------------------------------
    def _advance_commits(self) -> None:
        for pt in list(self._pending):
            pending = self._pending[pt]
            nxt = self._next_commit.get(pt)
            if nxt is None:
                continue
            max_consumed = self._max_consumed.get(pt, -1)
            while nxt not in pending and nxt <= max_consumed:
                nxt += 1
            self._next_commit[pt] = nxt

    def take_committable(self) -> dict[tuple[str, int], int]:
        """Return partition -> next offset safe to commit since the last call."""
        result = {
            pt: nxt
            for pt, nxt in self._next_commit.items()
            if nxt != self._last_committed.get(pt)
        }
        self._last_committed.update(result)
        return result

    # -- correlated incident shape ---------------------------------------
    def _build(self, group: _OpenGroup, *, closed_at: float) -> dict[str, Any]:
        members = sorted(
            group.members,
            key=lambda member: (
                str(
                    member.incident.get("first_seen")
                    or member.incident.get("window_start")
                    or member.incident.get("created_at")
                    or ""
                ),
                str(member.incident.get("incident_id", "")),
            ),
        )
        first = members[0]
        first_incident = first.incident
        member_summaries = [_member_summary(member.incident, member.workload) for member in members]
        alertnames: list[str] = []
        for summary in member_summaries:
            name = summary["alertname"]
            if name and name not in alertnames:
                alertnames.append(name)
        member_types = [str(member.incident.get("type", "")) for member in members]
        types: list[str] = []
        for value in member_types:
            if value and value not in types:
                types.append(value)
        dominant_type = _dominant(member_types) or "unknown"
        severities = [str(member.incident.get("severity", "info")) for member in members]
        severity = max_severity(severities)
        event_count = sum(_event_count(member.incident) for member in members)
        first_seen = str(
            first_incident.get("first_seen")
            or first_incident.get("window_start")
            or first_incident.get("created_at")
            or ""
        )
        last_candidates = [
            str(
                member.incident.get("last_seen")
                or member.incident.get("window_end")
                or member.incident.get("created_at")
                or ""
            )
            for member in members
        ]
        last_seen = max([value for value in last_candidates if value] or [first_seen])
        window_start = str(first_incident.get("window_start") or first_seen)
        window_end = str(
            max(
                [str(member.incident.get("window_end") or "") for member in members]
                + [first_incident.get("window_end") or "", last_seen]
            )
        )
        member_incident_ids = [summary["incident_id"] for summary in member_summaries]
        # Deterministic on the group key and the complete member set, so a
        # redelivery of the same group produces the same id (downstream dedupe)
        # while a differently-composed group gets a different id.
        identity = ",".join(sorted(member_incident_ids)) or first_seen
        correlation_id = str(
            uuid.uuid5(uuid.NAMESPACE_URL, f"edap:correlation:{group.group_key}:{identity}")
        )
        created_at = self._now_iso()
        base_event = _event_of(first_incident)
        base_payload = base_event.get("payload") if isinstance(base_event.get("payload"), dict) else {}
        merged_payload: dict[str, Any] = {
            "alertname": alertnames[0] if alertnames else "CorrelatedAlertStorm",
            "alertnames": list(alertnames),
            "status": "firing",
            "labels": dict(base_payload.get("labels") or first.workload.get("labels") or {}),
            "annotations": {
                "summary": (
                    f"{len(members)} alerts correlated for {group.group_key}"
                    f" ({', '.join(alertnames) or dominant_type})"
                ),
                "description": (
                    f"Correlated incident {correlation_id}: member_incidents="
                    f"{len(members)} event_count={event_count} types={types}"
                ),
            },
            "correlated_alerts": [
                {
                    "incident_id": summary["incident_id"],
                    "alertname": summary["alertname"],
                    "type": summary["type"],
                    "severity": summary["severity"],
                    "event_count": summary["event_count"],
                    "fingerprint": summary["fingerprint"],
                    "namespace": summary["namespace"],
                    "pod": summary["pod"],
                    "deployment": summary["deployment"],
                    "event_id": summary["event_id"],
                    "first_seen": summary["first_seen"],
                    "last_seen": summary["last_seen"],
                    "annotations": summary["annotations"],
                }
                for summary in member_summaries
            ],
            "group_key": group.group_key,
            "correlation_id": correlation_id,
            "member_incident_ids": member_incident_ids,
            "member_count": len(members),
            "event_count": event_count,
        }
        merged_event = {
            "schema_version": SCHEMA_VERSION,
            "event_id": str(
                uuid.uuid5(uuid.NAMESPACE_URL, f"edap:correlated-event:{correlation_id}")
            ),
            "source": "correlator",
            "type": dominant_type,
            "severity": severity,
            "fingerprint": f"correlated:{group.group_key}",
            "occurred_at": first_seen or created_at,
            "trace_id": correlation_id,
            "payload": merged_payload,
        }
        return {
            "schema_version": SCHEMA_VERSION,
            "incident_id": correlation_id,
            "correlation_id": correlation_id,
            "type": dominant_type,
            "severity": severity,
            "fingerprint": f"correlated:{group.group_key}",
            "source": "correlator",
            "window_start": window_start,
            "window_end": window_end,
            "window_seconds": int(self.window_seconds),
            "event_count": event_count,
            "first_seen": first_seen,
            "last_seen": last_seen,
            "created_at": created_at,
            "trace_id": correlation_id,
            "event": merged_event,
            "correlation": {
                "correlation_id": correlation_id,
                "group_key": group.group_key,
                "workload": {
                    "namespace": group.workload.get("namespace", "unknown"),
                    "kind": group.workload.get("kind", "fallback"),
                    "target": group.workload.get("target", ""),
                    "deployment": group.workload.get("deployment", ""),
                    "pod": group.workload.get("pod", ""),
                    "pvc": group.workload.get("pvc", ""),
                },
                "alertnames": alertnames,
                "types": types,
                "max_severity": severity,
                "event_count": event_count,
                "member_count": len(members),
                "member_incident_ids": member_incident_ids,
                "members": member_summaries,
                "grouping": {
                    "strategy": "workload_key+first_anchor_window",
                    "window_seconds": int(self.window_seconds),
                    "identity": "namespace+deployment|pvc, fallback namespace+alertname/type",
                    "closed_at": self._now_iso() if closed_at else created_at,
                },
            },
        }


class CorrelatorService:
    """Kafka consumer/producer wrapper around :class:`Correlator`."""

    def __init__(
        self,
        bootstrap_servers: list[str],
        *,
        input_topic: str = DEFAULT_INPUT_TOPIC,
        output_topic: str = DEFAULT_OUTPUT_TOPIC,
        group_id: str = DEFAULT_GROUP_ID,
        window_seconds: float = DEFAULT_WINDOW_SECONDS,
        auto_offset_reset: str = DEFAULT_AUTO_OFFSET_RESET,
        retry_delay: float = 2.0,
        poll_timeout: float = 0.5,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.input_topic = input_topic
        self.output_topic = output_topic
        self.group_id = group_id
        self.window_seconds = window_seconds
        self.auto_offset_reset = auto_offset_reset
        self.retry_delay = retry_delay
        self.poll_timeout = poll_timeout
        self.correlator = Correlator(window_seconds=window_seconds)

    @classmethod
    def from_env(cls) -> CorrelatorService:
        brokers = [
            item.strip()
            for item in os.getenv("KAFKA_BOOTSTRAP", "localhost:29092").split(",")
            if item.strip()
        ]
        return cls(
            brokers,
            input_topic=os.getenv("INCIDENTS_TOPIC", DEFAULT_INPUT_TOPIC),
            output_topic=os.getenv("CORRELATED_INCIDENTS_TOPIC", DEFAULT_OUTPUT_TOPIC),
            group_id=os.getenv("CORRELATOR_GROUP_ID", DEFAULT_GROUP_ID),
            window_seconds=float(
                os.getenv("CORRELATION_WINDOW_SECONDS", str(DEFAULT_WINDOW_SECONDS))
            ),
            auto_offset_reset=os.getenv(
                "CORRELATOR_AUTO_OFFSET_RESET", DEFAULT_AUTO_OFFSET_RESET
            ),
            retry_delay=float(os.getenv("CORRELATOR_RETRY_DELAY_SECONDS", "2")),
        )

    async def _produce(self, producer: Any, outputs: list[dict[str, Any]]) -> int:
        for correlated in outputs:
            ok = False
            last_exc: Exception | None = None
            for attempt in range(3):
                try:
                    await producer.send_and_wait(
                        self.output_topic,
                        value=correlated,
                        key=correlated.get("incident_id", ""),
                    )
                    ok = True
                    break
                except Exception as exc:  # noqa: BLE001 - retried, then crashes the loop
                    last_exc = exc
                    logger.warning(
                        "produce correlated incident %s failed (attempt %d): %s",
                        correlated.get("incident_id"),
                        attempt + 1,
                        exc,
                    )
                    await asyncio.sleep(self.retry_delay * (attempt + 1))
            if not ok:
                raise RuntimeError(
                    f"could not produce correlated incident {correlated.get('incident_id')}: {last_exc}"
                )
        return len(outputs)

    async def _commit(self, consumer: Any) -> int:
        commits = self.correlator.take_committable()
        if not commits:
            return 0
        from aiokafka import TopicPartition

        offsets = {TopicPartition(topic, partition): next_offset for (topic, partition), next_offset in commits.items()}
        await consumer.commit(offsets)
        return len(offsets)

    async def run(
        self,
        *,
        max_messages: int | None = None,
        max_seconds: float | None = None,
    ) -> dict[str, Any]:
        """Consume until cancelled, `max_messages`, or `max_seconds`.

        Open groups are flushed on every exit path (including cancellation and
        errors in the loop), matching the graceful-shutdown semantics.
        """
        from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

        consumer = AIOKafkaConsumer(
            self.input_topic,
            bootstrap_servers=self.bootstrap_servers,
            group_id=self.group_id,
            enable_auto_commit=False,
            auto_offset_reset=self.auto_offset_reset,
            max_poll_interval_ms=600000,
        )
        producer = AIOKafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            acks="all",
            enable_idempotence=True,
            value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
            key_serializer=lambda key: str(key).encode("utf-8"),
        )
        await consumer.start()
        await producer.start()
        processed = 0
        emitted = 0
        started = time.monotonic()
        flushes = 0
        try:
            while max_messages is None or processed < max_messages:
                if max_seconds is not None and (time.monotonic() - started) >= max_seconds:
                    break
                record = None
                try:
                    record = await asyncio.wait_for(consumer.getone(), timeout=self.poll_timeout)
                except asyncio.TimeoutError:
                    record = None
                if record is not None:
                    try:
                        incident = json.loads(record.value)
                        if not isinstance(incident, dict):
                            raise TypeError("incident value must be a JSON object")
                    except (ValueError, TypeError) as exc:
                        logger.error(
                            "poison incident at %s[%s]@%s: %s",
                            record.topic,
                            record.partition,
                            record.offset,
                            exc,
                        )
                        self.correlator.note_unparseable(
                            topic=record.topic, partition=record.partition, offset=record.offset
                        )
                        await self._commit(consumer)
                        processed += 1
                        continue
                    outputs = self.correlator.add(
                        incident,
                        topic=record.topic,
                        partition=record.partition,
                        offset=record.offset,
                    )
                    emitted += await self._produce(producer, outputs)
                    flushes += len(outputs)
                    await self._commit(consumer)
                    processed += 1
                    logger.info(
                        "incident %s (%s) -> group %s; open groups=%s",
                        incident.get("incident_id"),
                        incident.get("type"),
                        infer_workload(incident)["key"],
                        self.correlator.open_groups(),
                    )
                else:
                    outputs = self.correlator.flush_due()
                    if outputs:
                        emitted += await self._produce(producer, outputs)
                        flushes += len(outputs)
                        await self._commit(consumer)
        except asyncio.CancelledError:
            # Graceful shutdown: emit open groups before propagating.
            outputs = self.correlator.flush_all()
            if outputs:
                emitted += await self._produce(producer, outputs)
                flushes += len(outputs)
                await self._commit(consumer)
            raise
        finally:
            try:
                outputs = self.correlator.flush_all()
                if outputs:
                    emitted += await self._produce(producer, outputs)
                    flushes += len(outputs)
                    await self._commit(consumer)
            except Exception as exc:  # noqa: BLE001 - never mask the original exit
                logger.error("flush on shutdown failed: %s", exc)
            await consumer.stop()
            await producer.stop()
        return {
            "processed": processed,
            "emitted": emitted,
            "flushes": flushes,
            "open_groups": self.correlator.open_groups(),
            "input_topic": self.input_topic,
            "output_topic": self.output_topic,
            "window_seconds": self.window_seconds,
        }


def main() -> None:
    parser = argparse.ArgumentParser(description="Correlate incident alerts into grouped incidents")
    parser.add_argument("--max-seconds", type=float, default=None, help="bounded run: flush and exit")
    parser.add_argument("--max-messages", type=int, default=None, help="stop after N input records")
    parser.add_argument("--window", type=float, default=None, help="override CORRELATION_WINDOW_SECONDS")
    args = parser.parse_args()
    from edap.env import load_env

    load_env()
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    service = CorrelatorService.from_env()
    if args.window is not None:
        service.window_seconds = args.window
        service.correlator.window_seconds = args.window
    logger.info(
        "correlator starting input=%s output=%s group=%s window=%.0fs reset=%s",
        service.input_topic,
        service.output_topic,
        service.group_id,
        service.window_seconds,
        service.auto_offset_reset,
    )
    try:
        result = asyncio.run(
            service.run(max_seconds=args.max_seconds, max_messages=args.max_messages)
        )
    except KeyboardInterrupt:
        result = {"interrupted": True}
    print(json.dumps(result, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
