// Package telemetry wires OpenTelemetry distributed tracing into the EDAP Go
// services and carries W3C Trace Context through Kafka record headers.
//
// Design rules:
//
//   - Tracing is opt-in and a strict no-op unless OTEL_EXPORTER_OTLP_ENDPOINT
//     (or OTEL_EXPORTER_OTLP_TRACES_ENDPOINT) is set: Init does not create an
//     exporter, does not touch the global tracer provider/propagator, Start
//     falls back to the OpenTelemetry no-op tracer, and Kafka header
//     injection/extraction is skipped entirely. Services therefore keep
//     starting and passing traffic when no collector/Tempo is available.
//   - The wire format between Go and Python is the W3C "traceparent" (and
//     "tracestate"/"baggage") carried in real Kafka record headers, not in the
//     event JSON. Event JSON remains the business contract; trace context is
//     transport metadata.
//   - Exports use OTLP/gRPC (default port 4317). The endpoint may be given as
//     "host:port" or as "http://host:port" / "https://host:port".
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Environment variables understood by this package (the standard OTel names
// so the same configuration works for the Python services and any collector).
const (
	EnvOTLPEndpoint       = "OTEL_EXPORTER_OTLP_ENDPOINT"
	EnvOTLPTracesEndpoint = "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"
	EnvServiceName        = "OTEL_SERVICE_NAME"
	EnvSDKDisabled        = "OTEL_SDK_DISABLED"
)

// tracerScope is the instrumentation scope name reported on every Go span.
const tracerScope = "github.com/BOSS-Dominic/Event-Driven-Agent/internal/telemetry"

// W3C trace-context header keys carried in Kafka record headers.
const (
	HeaderTraceparent = "traceparent"
	HeaderTracestate  = "tracestate"
	HeaderBaggage     = "baggage"
)

// enabled is true only after Init successfully configured a real exporter. All
// instrumentation helpers check it so an unset endpoint is a true no-op.
var enabled atomic.Bool

// Enabled reports whether a real OTLP tracer provider is active.
func Enabled() bool { return enabled.Load() }

// Endpoint returns the configured OTLP endpoint (traces-specific variable wins
// over the generic one, matching the OpenTelemetry environment specification).
func Endpoint() string {
	if v := strings.TrimSpace(os.Getenv(EnvOTLPTracesEndpoint)); v != "" {
		return v
	}
	return strings.TrimSpace(os.Getenv(EnvOTLPEndpoint))
}

// ServiceName returns OTEL_SERVICE_NAME or defaultName when unset.
func ServiceName(defaultName string) string {
	if v := strings.TrimSpace(os.Getenv(EnvServiceName)); v != "" {
		return v
	}
	return defaultName
}

func sdkDisabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(EnvSDKDisabled))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

// Init configures the global OpenTelemetry tracer provider and W3C propagator
// from the environment. It returns a shutdown function that flushes buffered
// spans; when the endpoint is unset (or OTEL_SDK_DISABLED=true) it returns a
// no-op shutdown and nil error, leaving all OpenTelemetry globals untouched.
//
// defaultService is used when OTEL_SERVICE_NAME is unset.
func Init(ctx context.Context, defaultService string) (func(context.Context) error, error) {
	noopShutdown := func(context.Context) error { return nil }
	if sdkDisabled() {
		return noopShutdown, nil
	}
	raw := Endpoint()
	if raw == "" {
		return noopShutdown, nil
	}
	hostPort, insecure, err := parseOTLPEndpoint(raw)
	if err != nil {
		return noopShutdown, err
	}

	opts := []otlptracegrpc.Option{
		otlptracegrpc.WithEndpoint(hostPort),
		otlptracegrpc.WithTimeout(5 * time.Second),
	}
	if insecure {
		opts = append(opts, otlptracegrpc.WithInsecure())
	}
	exporter, err := otlptracegrpc.New(ctx, opts...)
	if err != nil {
		return noopShutdown, fmt.Errorf("create OTLP trace exporter for %q: %w", raw, err)
	}

	res, err := resource.Merge(
		resource.Default(),
		resource.NewSchemaless(
			attribute.String("service.name", ServiceName(defaultService)),
			attribute.String("deployment.environment.name", envOr("DEPLOY_ENV", "local")),
		),
	)
	if err != nil {
		return noopShutdown, fmt.Errorf("build OTel resource: %w", err)
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		// ParentBased(AlwaysSample) honours an upstream sampling decision
		// (traceparent flags) and samples roots, which is what a demo/dev stack
		// wants. Override with OTEL_TRACES_SAMPLER only via code changes.
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.AlwaysSample())),
		sdktrace.WithBatcher(exporter,
			sdktrace.WithBatchTimeout(500*time.Millisecond),
			sdktrace.WithExportTimeout(10*time.Second),
		),
	)

	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		slog.Warn("opentelemetry error", "error", err)
	}))
	enabled.Store(true)

	return func(shutdownCtx context.Context) error {
		enabled.Store(false)
		return tp.Shutdown(shutdownCtx)
	}, nil
}

// parseOTLPEndpoint turns a configured endpoint into the host:port expected by
// the OTLP/gRPC exporter plus whether the connection is plaintext.
func parseOTLPEndpoint(raw string) (hostPort string, insecure bool, err error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", true, errors.New("empty OTLP endpoint")
	}
	if !strings.Contains(raw, "://") {
		// Bare host:port is treated as plaintext gRPC, matching the local Tempo
		// deployment and the Python exporter default.
		return strings.TrimSuffix(raw, "/"), true, nil
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", true, fmt.Errorf("parse OTLP endpoint %q: %w", raw, err)
	}
	if u.Host == "" {
		return "", true, fmt.Errorf("OTLP endpoint %q has no host", raw)
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "grpc":
		return u.Host, true, nil
	case "https", "grpcs":
		return u.Host, false, nil
	default:
		return "", true, fmt.Errorf("unsupported OTLP endpoint scheme %q in %q", u.Scheme, raw)
	}
}

func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

// Tracer returns the package instrumentation tracer. Without Init it resolves
// to OpenTelemetry's no-op tracer.
func Tracer() trace.Tracer { return otel.Tracer(tracerScope) }

// Start begins a span. When tracing is disabled it returns a no-op span (the
// returned context is unchanged) so callers need no branching.
func Start(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	return Tracer().Start(ctx, name, opts...)
}

// StartProducerSpan starts a Kafka producer span for topic and injects the
// current W3C trace context into the returned Kafka headers. It is the single
// place that attaches "traceparent" to a produced record.
func StartProducerSpan(ctx context.Context, topic string) (context.Context, trace.Span, []kafka.Header) {
	ctx, span := Start(ctx, "kafka.produce "+topic,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.operation.type", "send"),
			attribute.String("messaging.destination.name", topic),
		),
	)
	headers := InjectKafkaHeaders(ctx, []kafka.Header{
		{Key: "content-type", Value: []byte("application/json")},
	})
	return ctx, span, headers
}

// StartConsumerSpan extracts the W3C trace context from Kafka record headers
// and starts a consumer span parented to it. The returned context carries the
// new span, so a downstream Produce call injects this span as the parent of the
// next hop.
func StartConsumerSpan(ctx context.Context, topic, groupID string, partition int, offset int64, headers []kafka.Header) (context.Context, trace.Span) {
	if Enabled() {
		ctx = ExtractKafkaHeaders(ctx, headers)
	}
	return Start(ctx, "kafka.consume "+topic,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.operation.type", "process"),
			attribute.String("messaging.destination.name", topic),
			attribute.String("messaging.consumer.group.name", groupID),
			attribute.Int("messaging.kafka.destination.partition", partition),
			attribute.Int64("messaging.kafka.message.offset", offset),
		),
	)
}

// ── Kafka header carrier (W3C Trace Context over record headers) ─────────────

// kafkaHeaderCarrier adapts kafka-go record headers to
// propagation.TextMapCarrier so the standard W3C propagator can read/write
// "traceparent", "tracestate" and "baggage" without any JSON involvement.
type kafkaHeaderCarrier []kafka.Header

func (c kafkaHeaderCarrier) Get(key string) string {
	for _, h := range c {
		if strings.EqualFold(h.Key, key) {
			return string(h.Value)
		}
	}
	return ""
}

func (c *kafkaHeaderCarrier) Set(key, value string) {
	for i := range *c {
		if strings.EqualFold((*c)[i].Key, key) {
			(*c)[i].Value = []byte(value)
			return
		}
	}
	*c = append(*c, kafka.Header{Key: key, Value: []byte(value)})
}

func (c kafkaHeaderCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for _, h := range c {
		keys = append(keys, h.Key)
	}
	return keys
}

// InjectKafkaHeaders returns a copy of headers with the W3C trace context from
// ctx merged in (traceparent/tracestate/baggage). Existing non-trace headers
// are preserved; an existing traceparent is replaced. When tracing is disabled
// headers is returned unchanged.
func InjectKafkaHeaders(ctx context.Context, headers []kafka.Header) []kafka.Header {
	if !Enabled() {
		return headers
	}
	out := make([]kafka.Header, len(headers), len(headers)+3)
	copy(out, headers)
	carrier := kafkaHeaderCarrier(out)
	otel.GetTextMapPropagator().Inject(ctx, &carrier)
	return []kafka.Header(carrier)
}

// ExtractKafkaHeaders returns a context carrying the remote span context found
// in the Kafka record headers (traceparent/tracestate/baggage). When tracing is
// disabled or no valid traceparent is present, ctx is returned unchanged.
func ExtractKafkaHeaders(ctx context.Context, headers []kafka.Header) context.Context {
	if !Enabled() || len(headers) == 0 {
		return ctx
	}
	carrier := kafkaHeaderCarrier(headers)
	return otel.GetTextMapPropagator().Extract(ctx, &carrier)
}

// TraceIDFromContext returns the W3C trace id of the active span, or "" when
// no span is recording (useful for structured logs and evidence scripts).
func TraceIDFromContext(ctx context.Context) string {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return ""
	}
	return sc.TraceID().String()
}

// ── HTTP server instrumentation ──────────────────────────────────────────────

// HTTPMiddleware wraps next with a server span. An incoming W3C "traceparent"
// header is honoured as the parent (so a caller can pin or continue a trace);
// otherwise the span becomes a new root. It is a pass-through when tracing is
// disabled. Span names and the http.route attribute use a low-cardinality
// route (webhook, /actions/{action_id}/approve, or method + path).
func HTTPMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !Enabled() {
			next.ServeHTTP(w, r)
			return
		}
		ctx := otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header))
		route := routeName(r)
		ctx, span := Start(ctx, r.Method+" "+route,
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(
				attribute.String("http.request.method", r.Method),
				attribute.String("http.route", route),
				attribute.String("url.path", r.URL.Path),
				attribute.String("server.address", r.Host),
			),
		)
		defer span.End()

		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r.WithContext(ctx))
		span.SetAttributes(attribute.Int("http.response.status_code", rec.status))
		if rec.status >= http.StatusInternalServerError {
			span.SetStatus(codes.Error, http.StatusText(rec.status))
		}
	})
}

// routeName maps a request to a low-cardinality route for span naming.
func routeName(r *http.Request) string {
	path := r.URL.Path
	if path == "" {
		path = "/"
	}
	if path == "/webhook" {
		return path
	}
	// /actions/{action_id}[/approve|/reject] -> keep the shape, not the id.
	if strings.HasPrefix(path, "/actions/") {
		parts := strings.Split(strings.Trim(path, "/"), "/")
		if len(parts) >= 2 {
			shape := "/actions/{action_id}"
			if len(parts) >= 3 && parts[2] != "" {
				shape += "/" + parts[2]
			}
			return shape
		}
	}
	return path
}

// statusRecorder captures the response status for the server span.
type statusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (r *statusRecorder) WriteHeader(status int) {
	if !r.wroteHeader {
		r.status = status
		r.wroteHeader = true
	}
	r.ResponseWriter.WriteHeader(status)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	if !r.wroteHeader {
		r.wroteHeader = true
	}
	return r.ResponseWriter.Write(b)
}

// Flush keeps streaming/SSE handlers working through the wrapper.
func (r *statusRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// Unwrap exposes the underlying writer to http.ResponseController.
func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }
