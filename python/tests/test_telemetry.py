"""Unit tests for the Python OpenTelemetry helpers (no Tempo/collector needed)."""
from __future__ import annotations

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import (
    NonRecordingSpan,
    SpanContext,
    SpanKind,
    TraceFlags,
    set_span_in_context,
)

from edap import telemetry

TRACE_ID = 0x4BF92F3577B34DA6A3CE929D0E0E4736
PARENT_SPAN_ID = 0x00F067AA0BA902B7
TRACE_ID_HEX = "4bf92f3577b34da6a3ce929d0e0e4736"
PARENT_SPAN_ID_HEX = "00f067aa0ba902b7"


def _valid_context() -> object:
    span_context = SpanContext(
        trace_id=TRACE_ID,
        span_id=PARENT_SPAN_ID,
        is_remote=False,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
    )
    return set_span_in_context(NonRecordingSpan(span_context))


@pytest.fixture
def disabled(monkeypatch: pytest.MonkeyPatch) -> None:
    """Force the no-op path, regardless of ambient OTEL_* variables."""
    monkeypatch.setattr(telemetry, "_ENABLED", False)
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_ENDPOINT", raising=False)
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", raising=False)
    monkeypatch.delenv("OTEL_SDK_DISABLED", raising=False)


def test_tracing_is_noop_without_endpoint(disabled: None) -> None:
    assert telemetry.setup_telemetry("edap-test") is False
    assert telemetry.is_enabled() is False

    with telemetry.start_span("parent") as span:
        assert span is None
        # None-tolerant helpers must not raise.
        telemetry.set_span_attributes(None, {"a": 1})
        telemetry.set_span_status(None, error=True, description="x")
        telemetry.record_exception(None, ValueError("x"))
        assert telemetry.inject_kafka_headers() == []

    assert telemetry.extract_kafka_context(
        [("traceparent", f"00-{TRACE_ID_HEX}-{PARENT_SPAN_ID_HEX}-01")]
    ) is None
    assert telemetry.inject_kafka_headers(_valid_context()) == []
    assert telemetry.inject_carrier(_valid_context()) == ()
    assert telemetry.inject_http_headers(_valid_context()) == {}
    assert telemetry.extract_http_context({"traceparent": "x"}) is None
    assert telemetry.trace_id_of() == ""
    telemetry.shutdown_telemetry()  # must be safe when disabled


def test_sdk_disabled_env_wins(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(telemetry, "_ENABLED", False)
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4317")
    monkeypatch.setenv("OTEL_SDK_DISABLED", "true")
    assert telemetry.setup_telemetry("edap-test") is False
    assert telemetry.is_enabled() is False


def test_kafka_headers_carry_w3c_traceparent(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(telemetry, "_ENABLED", True)
    ctx = _valid_context()

    headers = telemetry.inject_kafka_headers(ctx)
    carrier = dict(headers)
    assert carrier.get("traceparent") == f"00-{TRACE_ID_HEX}-{PARENT_SPAN_ID_HEX}-01".encode()
    assert all(isinstance(key, str) and isinstance(value, bytes) for key, value in headers)

    # Bytes headers (as delivered by aiokafka) are decoded and extracted.
    extracted = telemetry.extract_kafka_context(
        [(key.encode(), value) for key, value in headers]
    )
    assert extracted is not None
    span_context = trace.get_current_span(extracted).get_span_context()
    assert span_context.is_valid
    assert span_context.is_remote
    assert format(span_context.trace_id, "032x") == TRACE_ID_HEX
    assert format(span_context.span_id, "016x") == PARENT_SPAN_ID_HEX


def test_extract_ignores_headers_without_traceparent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(telemetry, "_ENABLED", True)
    assert telemetry.extract_kafka_context([("content-type", b"application/json")]) is None


def test_http_and_grpc_carriers(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(telemetry, "_ENABLED", True)
    ctx = _valid_context()

    metadata = dict(telemetry.inject_carrier(ctx))
    assert metadata["traceparent"] == f"00-{TRACE_ID_HEX}-{PARENT_SPAN_ID_HEX}-01"
    assert telemetry.inject_http_headers(ctx)["traceparent"] == metadata["traceparent"]

    extracted = telemetry.extract_http_context(
        {"Traceparent": f"00-{TRACE_ID_HEX}-{PARENT_SPAN_ID_HEX}-01"}
    )
    span_context = trace.get_current_span(extracted).get_span_context()
    assert format(span_context.trace_id, "032x") == TRACE_ID_HEX


def test_consumer_span_parents_from_headers_and_propagates_to_produce(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The core propagation contract for the Python consumer.

    A consumer span must be parented to the traceparent in the consumed Kafka
    record headers, and the actions record it produces must carry a traceparent
    referencing the producer span (same trace id, new span id) — not the event
    JSON trace_id.
    """
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    trace.set_tracer_provider(provider)
    monkeypatch.setattr(telemetry, "_ENABLED", True)

    incoming = [("traceparent", f"00-{TRACE_ID_HEX}-{PARENT_SPAN_ID_HEX}-01".encode())]
    parent_context = telemetry.extract_kafka_context(incoming)
    assert parent_context is not None

    with telemetry.start_span(
        "kafka.consume incidents",
        kind="consumer",
        context=parent_context,
        attributes={"messaging.destination.name": "incidents"},
    ) as consumer_span:
        assert consumer_span is not None
        assert telemetry.trace_id_of() == TRACE_ID_HEX

        with telemetry.start_span(
            "kafka.produce actions", kind="producer", attributes={"edap.action_id": "a-1"}
        ) as producer_span:
            assert producer_span is not None
            produced_headers = telemetry.inject_kafka_headers()
            telemetry.set_span_attributes(producer_span, {"edap.trace_headers": ["traceparent"]})

    spans = {span.name: span for span in exporter.get_finished_spans()}
    assert set(spans) == {"kafka.consume incidents", "kafka.produce actions"}

    consumer = spans["kafka.consume incidents"]
    producer = spans["kafka.produce actions"]
    assert consumer.kind is SpanKind.CONSUMER
    assert producer.kind is SpanKind.PRODUCER

    # Child of the remote parent from the Kafka headers.
    assert format(consumer.context.trace_id, "032x") == TRACE_ID_HEX
    assert format(consumer.parent.span_id, "016x") == PARENT_SPAN_ID_HEX
    assert consumer.parent.is_remote
    assert consumer.attributes["messaging.destination.name"] == "incidents"

    # Producer span is a child of the consumer span, in the same trace.
    assert format(producer.parent.span_id, "016x") == format(consumer.context.span_id, "016x")
    assert format(producer.context.trace_id, "032x") == TRACE_ID_HEX
    assert format(producer.context.span_id, "016x") != format(consumer.context.span_id, "016x")

    # The actions record header points at the producer span, not the remote parent.
    produced = dict(produced_headers)
    expected = (
        f"00-{TRACE_ID_HEX}-{format(producer.context.span_id, '016x')}-01"
    ).encode()
    assert produced["traceparent"] == expected

    provider.shutdown()
