"""OpenTelemetry tracing for the EDAP Python services.

The Python side of the Tier 2 tracing story. Three rules:

1. **Opt-in, never required.** Tracing is a strict no-op unless
   ``OTEL_EXPORTER_OTLP_ENDPOINT`` (or ``OTEL_EXPORTER_OTLP_TRACES_ENDPOINT``)
   is set. The app starts, the consumer consumes, the API serves and the unit
   tests pass with no Tempo/collector running and with the OpenTelemetry
   packages missing; in that case every helper below returns immediately.
2. **W3C Trace Context on the wire.** Trace context travels in real Kafka
   record headers (``traceparent``/``tracestate``/``baggage``) and in gRPC
   metadata, never in the event/business JSON. ``extract_kafka_context`` reads
   the consumed record headers and ``inject_kafka_headers`` writes the outgoing
   produce headers.
3. **OTLP/gRPC export.** Spans are exported to the Tempo/OTLP endpoint at
   ``OTEL_EXPORTER_OTLP_ENDPOINT`` (default OTLP/gRPC port 4317). The endpoint
   is read by the OpenTelemetry exporter itself so the standard env vars apply;
   an ``http://`` URL selects an insecure channel.

Instrumentation entry points:

- ``consumer.py``: a ``kafka.consume incidents`` consumer span per incident
  (parented from the record headers) and a ``kafka.produce actions`` producer
  span whose traceparent is injected into the actions record headers;
- ``agent.py``: an ``agent.diagnose`` span (attributes/status) with one
  ``tool <name>`` client span per MCP tool call;
- ``api.py``: an HTTP server span per request with the incoming traceparent
  honoured;
- ``toolclient.py``: a gRPC client span per ToolService call with trace context
  injected into the gRPC metadata.
"""
from __future__ import annotations

import logging
import os
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from typing import Any

logger = logging.getLogger("edap.telemetry")

# Instrumentation scope name reported on Python spans.
TRACER_NAME = "edap.telemetry"

# W3C trace-context header keys carried in Kafka record headers.
HEADER_TRACEPARENT = "traceparent"
HEADER_TRACESTATE = "tracestate"
HEADER_BAGGAGE = "baggage"

_ENABLED = False
_PROVIDER: Any = None
_OTEL_AVAILABLE = False

try:  # The API package is enough for the no-op path; the SDK is imported lazily.
    from opentelemetry import propagate as _otel_propagate
    from opentelemetry import trace as _otel_trace
    from opentelemetry.trace import SpanKind as _SpanKind
    from opentelemetry.trace import Status as _Status
    from opentelemetry.trace import StatusCode as _StatusCode

    _OTEL_AVAILABLE = True
except Exception as _exc:  # noqa: BLE001  # pragma: no cover - exercised only without the packages
    logger.debug("opentelemetry API is not installed; tracing will be a no-op: %s", _exc)

_KIND_MAP: dict[str, Any] = (
    {
        "internal": _SpanKind.INTERNAL,
        "server": _SpanKind.SERVER,
        "client": _SpanKind.CLIENT,
        "producer": _SpanKind.PRODUCER,
        "consumer": _SpanKind.CONSUMER,
    }
    if _OTEL_AVAILABLE
    else {}
)


def endpoint_from_env() -> str:
    """Return the configured OTLP endpoint (traces-specific variable wins)."""
    return (
        os.getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
        or os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
        or ""
    ).strip()


def _sdk_disabled() -> bool:
    return os.getenv("OTEL_SDK_DISABLED", "").strip().lower() in {"1", "true", "yes", "on"}


def is_enabled() -> bool:
    """True only after ``setup_telemetry`` installed a real OTLP exporter."""
    return _ENABLED


def setup_telemetry(service_name: str = "edap-agent") -> bool:
    """Configure the global tracer provider and W3C propagator from the env.

    Returns True when tracing is active. Idempotent and safe to call from every
    entry point: calling it with no endpoint configured (or with
    ``OTEL_SDK_DISABLED=true``) does nothing and returns False. It is also safe
    to call again after ``.env`` has been loaded: if the first call saw no
    endpoint, a later call with the env populated still initialises tracing.
    """
    global _ENABLED, _PROVIDER

    if _ENABLED:
        return True
    if not _OTEL_AVAILABLE or _sdk_disabled():
        return False
    if not endpoint_from_env():
        return False

    try:
        from opentelemetry.baggage.propagation import W3CBaggagePropagator
        from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
        from opentelemetry.propagate import set_global_textmap
        from opentelemetry.propagators.composite import CompositePropagator
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor
        from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
    except Exception as exc:  # noqa: BLE001  # pragma: no cover - packaging issue only
        logger.warning("OpenTelemetry SDK/exporter unavailable; tracing disabled: %s", exc)
        return False

    try:
        resource = Resource.create(
            {
                "service.name": os.getenv("OTEL_SERVICE_NAME") or service_name,
                "deployment.environment.name": os.getenv("DEPLOY_ENV", "local"),
            }
        )
        provider = TracerProvider(resource=resource)
        # The exporter reads OTEL_EXPORTER_OTLP_ENDPOINT / ..._TRACES_ENDPOINT and
        # the insecure/TLS scheme from the standard environment variables.
        exporter = OTLPSpanExporter()
        provider.add_span_processor(
            BatchSpanProcessor(exporter, schedule_delay_millis=500)
        )
        _otel_trace.set_tracer_provider(provider)
        set_global_textmap(
            CompositePropagator([TraceContextTextMapPropagator(), W3CBaggagePropagator()])
        )
    except Exception as exc:  # noqa: BLE001  # pragma: no cover - defensive; tracing must never break the app
        logger.warning("OpenTelemetry setup failed; tracing disabled: %s", exc)
        return False

    _PROVIDER = provider
    _ENABLED = True
    logger.info(
        "OpenTelemetry tracing enabled service=%s endpoint=%s",
        os.getenv("OTEL_SERVICE_NAME") or service_name,
        endpoint_from_env(),
    )
    return True


def shutdown_telemetry(timeout_millis: int = 5000) -> None:
    """Flush and stop the provider. Safe to call when tracing is disabled."""
    global _ENABLED, _PROVIDER
    if not _ENABLED or _PROVIDER is None:
        return
    try:
        _PROVIDER.shutdown()
    except Exception as exc:  # noqa: BLE001  # pragma: no cover - shutdown must not raise
        logger.warning("OpenTelemetry shutdown failed: %s", exc)
    finally:
        _ENABLED = False
        _PROVIDER = None


def _clean_attributes(attributes: Mapping[str, Any] | None) -> dict[str, Any]:
    cleaned: dict[str, Any] = {}
    for key, value in (attributes or {}).items():
        if value is None:
            continue
        if isinstance(value, (str, bool, int, float)):
            cleaned[str(key)] = value
        elif isinstance(value, (list, tuple)) and all(
            isinstance(item, (str, bool, int, float)) for item in value
        ):
            cleaned[str(key)] = list(value)
        else:
            cleaned[str(key)] = str(value)
    return cleaned


@contextmanager
def start_span(
    name: str,
    *,
    kind: str = "internal",
    context: Any = None,
    attributes: Mapping[str, Any] | None = None,
) -> Iterator[Any]:
    """Start a span as the current span for the duration of the block.

    Yields the real OpenTelemetry span when tracing is enabled, or ``None``
    when it is disabled; callers must therefore only use the ``set_*`` helpers
    below (which accept ``None``) or guard on the yielded value. Exceptions are
    recorded on the span and mark it as errored, then re-raised unchanged.

    ``kind`` is one of internal/server/client/producer/consumer. ``context`` is
    an OpenTelemetry Context (for example from ``extract_kafka_context``) used
    as the parent; ``None`` means "continue the current context".
    """
    if not _ENABLED:
        yield None
        return
    tracer = _otel_trace.get_tracer(TRACER_NAME)
    span_kind = _KIND_MAP.get(kind, _SpanKind.INTERNAL)
    with tracer.start_as_current_span(
        name,
        context=context,
        kind=span_kind,
        attributes=_clean_attributes(attributes),
        record_exception=True,
        set_status_on_exception=True,
    ) as span:
        yield span


def set_span_attributes(span: Any, attributes: Mapping[str, Any] | None) -> None:
    """Attach attributes to a span; no-op for ``None``/disabled spans."""
    if span is None or not attributes:
        return
    try:
        for key, value in _clean_attributes(attributes).items():
            span.set_attribute(key, value)
    except Exception:  # pragma: no cover - instrumentation must not break business logic
        logger.debug("failed to set span attributes", exc_info=True)


def set_span_status(span: Any, *, error: bool = False, description: str = "") -> None:
    """Set a span's status. Only error status is set explicitly; success stays UNSET."""
    if span is None or not error:
        return
    try:
        span.set_status(_Status(_StatusCode.ERROR, description or None))
    except Exception:  # pragma: no cover
        logger.debug("failed to set span status", exc_info=True)


def record_exception(span: Any, exc: BaseException) -> None:
    """Record an exception on a span (no-op for ``None``/disabled spans)."""
    if span is None:
        return
    try:
        span.record_exception(exc)
    except Exception:  # pragma: no cover
        logger.debug("failed to record span exception", exc_info=True)


def trace_id_of(context: Any = None) -> str:
    """Return the active W3C trace id as 32 hex chars, or "" when unavailable."""
    if not _ENABLED:
        return ""
    try:
        span = _otel_trace.get_current_span(context)
        span_context = span.get_span_context()
        if span_context is None or not span_context.is_valid:
            return ""
        return format(span_context.trace_id, "032x")
    except Exception:  # noqa: BLE001  # pragma: no cover
        return ""


# ── W3C trace context over Kafka record headers ───────────────────────────────


def _header_map(headers: Iterable[Sequence[Any]] | None) -> dict[str, str]:
    """Normalise aiokafka headers ([(key, bytes|str), ...]) to a string map."""
    carrier: dict[str, str] = {}
    for item in headers or []:
        try:
            key, value = item[0], item[1]
        except (TypeError, IndexError, KeyError):
            continue
        if isinstance(key, (bytes, bytearray, memoryview)):
            key = bytes(key).decode("utf-8", "replace")
        if isinstance(value, (bytes, bytearray, memoryview)):
            value = bytes(value).decode("utf-8", "replace")
        carrier[str(key).lower()] = str(value)
    return carrier


def extract_kafka_context(headers: Iterable[Sequence[Any]] | None, context: Any = None) -> Any:
    """Extract W3C trace context from real Kafka record headers.

    Returns an OpenTelemetry Context carrying the remote parent span context, or
    ``None`` when tracing is disabled or the headers carry no valid traceparent.
    """
    if not _ENABLED:
        return None
    carrier = _header_map(headers)
    if not carrier:
        return context
    try:
        extracted = _otel_propagate.extract(carrier, context=context)
        if not _otel_trace.get_current_span(extracted).get_span_context().is_valid:
            return context
        return extracted
    except Exception:  # pragma: no cover - malformed headers must never crash the consumer
        logger.debug("failed to extract trace context from Kafka headers", exc_info=True)
        return context


def inject_kafka_headers(context: Any = None) -> list[tuple[str, bytes]]:
    """Build Kafka record headers carrying the active W3C trace context.

    Returns ``[(b"traceparent", b"00-..."), ...]`` (plus tracestate/baggage when
    present). Empty list when tracing is disabled or there is no active span.
    The returned headers are meant for ``AIOKafkaProducer.send_and_wait(headers=...)``.
    """
    if not _ENABLED:
        return []
    try:
        carrier: dict[str, str] = {}
        _otel_propagate.inject(carrier, context=context)
        return [(key, value.encode("utf-8")) for key, value in carrier.items()]
    except Exception:  # pragma: no cover
        logger.debug("failed to inject trace context into Kafka headers", exc_info=True)
        return []


# ── HTTP and gRPC carriers ────────────────────────────────────────────────────


def extract_http_context(headers: Mapping[str, Any]) -> Any:
    """Extract W3C trace context from incoming HTTP headers (case-insensitive)."""
    if not _ENABLED or not headers:
        return None
    try:
        carrier = {str(key).lower(): str(value) for key, value in headers.items()}
        return _otel_propagate.extract(carrier)
    except Exception:  # pragma: no cover
        logger.debug("failed to extract trace context from HTTP headers", exc_info=True)
        return None


def inject_carrier(context: Any = None) -> tuple[tuple[str, str], ...]:
    """Build text-map headers (gRPC metadata) for the active trace context."""
    if not _ENABLED:
        return ()
    try:
        carrier: dict[str, str] = {}
        _otel_propagate.inject(carrier, context=context)
        return tuple(carrier.items())
    except Exception:  # noqa: BLE001  # pragma: no cover
        return ()


def inject_http_headers(context: Any = None) -> dict[str, str]:
    """Build HTTP headers for the active trace context (for outbound calls)."""
    if not _ENABLED:
        return {}
    try:
        carrier: dict[str, str] = {}
        _otel_propagate.inject(carrier, context=context)
        return carrier
    except Exception:  # noqa: BLE001  # pragma: no cover
        return {}
