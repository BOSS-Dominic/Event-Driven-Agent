"""Kafka consumer: incidents -> diagnosis agent -> actions.

The consumer uses a dedicated group (default ``agent``), manual commits, and a
deterministic action_id (uuid5 of incident_id) so redelivery or replays are
idempotent for the executor. A message is committed only after the action has
been produced; agent failures re-seek the message and retry after a delay.

Run (with tool-service, FastMCP and an LLM configured):

    python -m edap.consumer
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import uuid
from datetime import datetime, timezone
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition

from edap import telemetry
from edap.agent import PROMPT_VERSION, create_agent_from_env
from edap.case_memory import CaseMemory

logger = logging.getLogger("edap.consumer")

SCHEMA_VERSION = "1.0"
DEFAULT_CORRELATED_TOPIC = "correlated_incidents"
DEFAULT_CORRELATED_GROUP = "agent-correlated"


def _env_true(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def build_action_message(
    incident: dict[str, Any],
    result: Any,
    model: str,
) -> dict[str, Any]:
    """Build the idempotent ``actions`` message from a DiagnosisResult."""
    diagnosis = result.diagnosis
    incident_id = str(incident.get("incident_id", ""))
    action_id = (
        str(uuid.uuid5(uuid.NAMESPACE_URL, f"edap:action:{incident_id}"))
        if incident_id
        else str(uuid.uuid4())
    )
    tool_log = list(getattr(result, "tool_log", []) or [])
    tools = sorted({entry.get("tool") for entry in tool_log if entry.get("tool")})
    agent_meta: dict[str, Any] = {
        "model": model,
        "prompt_version": PROMPT_VERSION,
        "steps": int(getattr(result, "step_count", 0)),
        "tool_calls": len(tool_log),
        "tools": tools,
    }
    # Additive traceability for the two new capabilities. `agent` has no
    # additionalProperties restriction in schemas/action.json and the Go
    # executor ignores unknown agent fields, so these are backward compatible.
    memory_cases = list(getattr(result, "memory_cases", []) or [])
    if getattr(result, "memory_enabled", False):
        agent_meta["memory"] = {
            "enabled": True,
            "cases_retrieved": len(memory_cases),
            "case_ids": [str(case.get("case_id", "")) for case in memory_cases],
            "scores": [case.get("score") for case in memory_cases],
            "context_chars": len(str(getattr(result, "memory_context", "") or "")),
        }
    correlation = (
        incident.get("correlation") if isinstance(incident.get("correlation"), dict) else {}
    )
    if correlation:
        agent_meta["correlation"] = {
            "correlated": True,
            "group_key": str(correlation.get("group_key", "")),
            "member_count": int(correlation.get("member_count") or 0),
            "member_incident_ids": list(correlation.get("member_incident_ids") or []),
            "alertnames": list(correlation.get("alertnames") or []),
            "max_severity": str(correlation.get("max_severity", "")),
            "window_seconds": int(correlation.get("grouping", {}).get("window_seconds", 0) or 0),
        }
    return {
        "schema_version": SCHEMA_VERSION,
        "action_id": action_id,
        "incident_id": incident_id,
        "incident_type": incident.get("type", ""),
        "fingerprint": incident.get("fingerprint", ""),
        "status": "proposed",
        "requires_approval": bool(getattr(diagnosis, "requires_approval", True)),
        "diagnosis": diagnosis.model_dump(),
        "agent": agent_meta,
        "created_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
    }


class IncidentConsumer:
    """Read incidents, diagnose each, produce actions; manual offset commits."""

    def __init__(
        self,
        bootstrap_servers: list[str],
        incidents_topic: str = "incidents",
        actions_topic: str = "actions",
        group_id: str = "agent",
        retry_delay: float = 2.0,
        auto_offset_reset: str = "earliest",
        memory: CaseMemory | None = None,
        record_cases: bool = True,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.incidents_topic = incidents_topic
        self.actions_topic = actions_topic
        self.group_id = group_id
        self.retry_delay = retry_delay
        self.auto_offset_reset = auto_offset_reset
        self.memory = memory
        self.record_cases = bool(record_cases)

    @classmethod
    def from_env(cls) -> IncidentConsumer:
        brokers = [
            item.strip()
            for item in os.getenv("KAFKA_BOOTSTRAP", "localhost:29092").split(",")
            if item.strip()
        ]
        # CORRELATE=true switches the consumer to the correlator's output topic
        # (and a distinct group by default, so the generic `agent` group's
        # offsets on `incidents` are never reused for `correlated_incidents`).
        correlate = _env_true("CORRELATE", False)
        if correlate:
            incidents_topic = os.getenv("CORRELATED_INCIDENTS_TOPIC", DEFAULT_CORRELATED_TOPIC)
            raw_group = (os.getenv("AGENT_GROUP_ID") or "").strip()
            group_id = raw_group or DEFAULT_CORRELATED_GROUP
            if group_id == "agent":
                group_id = DEFAULT_CORRELATED_GROUP
        else:
            incidents_topic = os.getenv("INCIDENTS_TOPIC", "incidents")
            group_id = os.getenv("AGENT_GROUP_ID", "agent")
        memory = CaseMemory.from_env() if _env_true("AGENT_MEMORY_ENABLED", False) else None
        record_cases = _env_true("AGENT_MEMORY_RECORD", True) if memory is not None else False
        return cls(
            bootstrap_servers=brokers,
            incidents_topic=incidents_topic,
            actions_topic=os.getenv("ACTIONS_TOPIC", "actions"),
            group_id=group_id,
            retry_delay=float(os.getenv("AGENT_RETRY_DELAY_SECONDS", "2")),
            auto_offset_reset=os.getenv("AGENT_AUTO_OFFSET_RESET", "earliest"),
            memory=memory,
            record_cases=record_cases,
        )

    async def run(self, agent: Any, max_messages: int | None = None) -> int:
        """Consume until cancelled (or until max_messages for a smoke test)."""
        consumer = AIOKafkaConsumer(
            self.incidents_topic,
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
        try:
            while max_messages is None or processed < max_messages:
                record = await consumer.getone()
                topic_partition = TopicPartition(record.topic, record.partition)

                # W3C trace context comes from the real Kafka record headers
                # (injected by the aggregator's producer), not from the event
                # JSON. With tracing disabled this returns None and every
                # span/header helper below is a no-op.
                parent_context = telemetry.extract_kafka_context(record.headers)
                with telemetry.start_span(
                    "kafka.consume " + str(record.topic),
                    kind="consumer",
                    context=parent_context,
                    attributes={
                        "messaging.system": "kafka",
                        "messaging.operation.type": "process",
                        "messaging.destination.name": str(record.topic),
                        "messaging.consumer.group.name": self.group_id,
                        "messaging.kafka.destination.partition": int(record.partition),
                        "messaging.kafka.message.offset": int(record.offset),
                    },
                ) as span:
                    try:
                        incident = json.loads(record.value)
                        if not isinstance(incident, dict):
                            raise TypeError("incident value must be a JSON object")
                    except (ValueError, TypeError) as exc:
                        telemetry.set_span_attributes(
                            span, {"edap.outcome": "poison_incident"}
                        )
                        telemetry.set_span_status(
                            span, error=True, description=f"poison incident: {exc}"
                        )
                        logger.error(
                            "poison incident at %s[%s]@%s: %s",
                            record.topic,
                            record.partition,
                            record.offset,
                            exc,
                        )
                        # Do not loop forever on bytes the agent can never parse.
                        await consumer.commit()
                        continue

                    telemetry.set_span_attributes(
                        span,
                        {
                            "edap.incident_id": str(incident.get("incident_id", "")),
                            "edap.incident_type": str(incident.get("type", "")),
                            "edap.fingerprint": str(incident.get("fingerprint", "")),
                        },
                    )

                    try:
                        result = await agent.diagnose(incident)
                        message = build_action_message(
                            incident, result, os.getenv("LLM_MODEL", "")
                        )
                        # Producer span: parented to the consumer span, and its
                        # traceparent is injected into the actions record
                        # headers so the Go executor continues the same trace.
                        with telemetry.start_span(
                            "kafka.produce " + self.actions_topic,
                            kind="producer",
                            attributes={
                                "messaging.system": "kafka",
                                "messaging.operation.type": "send",
                                "messaging.destination.name": self.actions_topic,
                                "edap.incident_id": message["incident_id"],
                                "edap.action_id": message["action_id"],
                            },
                        ) as produce_span:
                            headers = telemetry.inject_kafka_headers()
                            metadata = await producer.send_and_wait(
                                self.actions_topic,
                                value=message,
                                key=message["incident_id"] or message["action_id"],
                                headers=headers,
                            )
                            telemetry.set_span_attributes(
                                produce_span,
                                {
                                    "messaging.kafka.destination.partition": int(
                                        getattr(metadata, "partition", -1)
                                    ),
                                    "messaging.kafka.message.offset": int(
                                        getattr(metadata, "offset", -1)
                                    ),
                                    "edap.trace_headers": sorted(
                                        key for key, _ in headers
                                    ),
                                },
                            )
                        # Persist the case (proposed outcome; feedback comes
                        # later from the executor) so the next similar incident
                        # can retrieve it. Memory is auxiliary: a write failure
                        # is logged and never blocks or retries the action.
                        if self.memory is not None and self.record_cases:
                            try:
                                saved = self.memory.record_case(
                                    incident,
                                    result.diagnosis,
                                    action_id=message["action_id"],
                                    source="live",
                                    outcome_state="proposed",
                                    metadata={
                                        "topic": str(record.topic),
                                        "partition": int(record.partition),
                                        "offset": int(record.offset),
                                        "prompt_version": PROMPT_VERSION,
                                        "model": os.getenv("LLM_MODEL", ""),
                                        "correlated": bool(
                                            isinstance(incident.get("correlation"), dict)
                                        ),
                                    },
                                )
                                telemetry.set_span_attributes(
                                    span,
                                    {
                                        "edap.memory.recorded": True,
                                        "edap.memory.case_id": str(saved.get("case_id", "")),
                                    },
                                )
                            except Exception:
                                logger.exception(
                                    "case memory write failed for incident %s (action still produced)",
                                    message["incident_id"],
                                )
                        await consumer.commit()
                        processed += 1
                        telemetry.set_span_attributes(
                            span,
                            {
                                "edap.outcome": "action_produced",
                                "edap.action_id": message["action_id"],
                            },
                        )
                        logger.info(
                            "action produced action_id=%s incident_id=%s",
                            message["action_id"],
                            message["incident_id"],
                        )
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        telemetry.set_span_attributes(span, {"edap.outcome": "retry"})
                        telemetry.record_exception(span, exc)
                        telemetry.set_span_status(
                            span, error=True, description=type(exc).__name__
                        )
                        logger.exception(
                            "agent failed for %s[%s]@%s; re-seeking after %.1fs",
                            record.topic,
                            record.partition,
                            record.offset,
                            self.retry_delay,
                        )
                        await consumer.seek(topic_partition, record.offset)
                        await asyncio.sleep(self.retry_delay)
        finally:
            await consumer.stop()
            await producer.stop()
        return processed


async def _main() -> None:
    # No-op unless OTEL_EXPORTER_OTLP_ENDPOINT is set; safe to call twice.
    telemetry.setup_telemetry("edap-consumer")
    agent = await create_agent_from_env()
    consumer = IncidentConsumer.from_env()
    await consumer.run(agent)


def main() -> None:
    from edap.env import load_env

    load_env()
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    telemetry.setup_telemetry("edap-consumer")
    try:
        asyncio.run(_main())
    finally:
        # Flush buffered spans so the last incident is exported before exit.
        telemetry.shutdown_telemetry()


if __name__ == "__main__":
    main()
