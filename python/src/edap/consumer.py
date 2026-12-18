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

from edap.agent import PROMPT_VERSION, create_agent_from_env

logger = logging.getLogger("edap.consumer")

SCHEMA_VERSION = "1.0"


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
    return {
        "schema_version": SCHEMA_VERSION,
        "action_id": action_id,
        "incident_id": incident_id,
        "incident_type": incident.get("type", ""),
        "fingerprint": incident.get("fingerprint", ""),
        "status": "proposed",
        "requires_approval": bool(getattr(diagnosis, "requires_approval", True)),
        "diagnosis": diagnosis.model_dump(),
        "agent": {
            "model": model,
            "prompt_version": PROMPT_VERSION,
            "steps": int(getattr(result, "step_count", 0)),
            "tool_calls": len(tool_log),
            "tools": tools,
        },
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
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.incidents_topic = incidents_topic
        self.actions_topic = actions_topic
        self.group_id = group_id
        self.retry_delay = retry_delay
        self.auto_offset_reset = auto_offset_reset

    @classmethod
    def from_env(cls) -> IncidentConsumer:
        brokers = [
            item.strip()
            for item in os.getenv("KAFKA_BOOTSTRAP", "localhost:29092").split(",")
            if item.strip()
        ]
        return cls(
            bootstrap_servers=brokers,
            incidents_topic=os.getenv("INCIDENTS_TOPIC", "incidents"),
            actions_topic=os.getenv("ACTIONS_TOPIC", "actions"),
            group_id=os.getenv("AGENT_GROUP_ID", "agent"),
            retry_delay=float(os.getenv("AGENT_RETRY_DELAY_SECONDS", "2")),
            auto_offset_reset=os.getenv("AGENT_AUTO_OFFSET_RESET", "earliest"),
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
                    # Do not loop forever on bytes the agent can never parse.
                    await consumer.commit()
                    continue

                try:
                    result = await agent.diagnose(incident)
                    message = build_action_message(incident, result, os.getenv("LLM_MODEL", ""))
                    await producer.send_and_wait(
                        self.actions_topic,
                        value=message,
                        key=message["incident_id"] or message["action_id"],
                    )
                    await consumer.commit()
                    processed += 1
                    logger.info(
                        "action produced action_id=%s incident_id=%s",
                        message["action_id"],
                        message["incident_id"],
                    )
                except asyncio.CancelledError:
                    raise
                except Exception:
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
    agent = await create_agent_from_env()
    consumer = IncidentConsumer.from_env()
    await consumer.run(agent)


def main() -> None:
    from edap.env import load_env

    load_env()
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    asyncio.run(_main())


if __name__ == "__main__":
    main()
