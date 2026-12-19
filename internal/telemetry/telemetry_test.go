package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

const (
	testTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	testParent  = "00f067aa0ba902b7"
)

// withRecordingTracer installs an in-memory SDK tracer provider + W3C
// propagator and marks tracing enabled for the duration of the test.
func withRecordingTracer(t *testing.T) *tracetest.InMemoryExporter {
	t.Helper()
	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	prevTP := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	prevEnabled := Enabled()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{},
	))
	enabled.Store(true)
	t.Cleanup(func() {
		enabled.Store(prevEnabled)
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(prevProp)
		_ = tp.Shutdown(context.Background())
	})
	return exporter
}

func spanContext(t *testing.T, traceID, spanID string) trace.SpanContext {
	t.Helper()
	tid, err := trace.TraceIDFromHex(traceID)
	if err != nil {
		t.Fatalf("parse trace id: %v", err)
	}
	sid, err := trace.SpanIDFromHex(spanID)
	if err != nil {
		t.Fatalf("parse span id: %v", err)
	}
	return trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    tid,
		SpanID:     sid,
		TraceFlags: trace.FlagsSampled,
	})
}

func headerValue(headers []kafka.Header, key string) (string, int) {
	value := ""
	count := 0
	for _, h := range headers {
		if h.Key == key {
			value = string(h.Value)
			count++
		}
	}
	return value, count
}

func TestParseOTLPEndpoint(t *testing.T) {
	cases := []struct {
		raw      string
		hostPort string
		insecure bool
		wantErr  bool
	}{
		{raw: "http://tempo:4317", hostPort: "tempo:4317", insecure: true},
		{raw: "https://collector.example:4317", hostPort: "collector.example:4317", insecure: false},
		{raw: "127.0.0.1:4317", hostPort: "127.0.0.1:4317", insecure: true},
		{raw: "  http://tempo:4317/  ", hostPort: "tempo:4317", insecure: true},
		{raw: "ftp://tempo:4317", wantErr: true},
		{raw: "http://", wantErr: true},
	}
	for _, tc := range cases {
		hostPort, insecure, err := parseOTLPEndpoint(tc.raw)
		if tc.wantErr {
			if err == nil {
				t.Errorf("parseOTLPEndpoint(%q) expected error, got %q insecure=%v", tc.raw, hostPort, insecure)
			}
			continue
		}
		if err != nil {
			t.Errorf("parseOTLPEndpoint(%q) unexpected error: %v", tc.raw, err)
			continue
		}
		if hostPort != tc.hostPort || insecure != tc.insecure {
			t.Errorf("parseOTLPEndpoint(%q) = (%q, %v), want (%q, %v)", tc.raw, hostPort, insecure, tc.hostPort, tc.insecure)
		}
	}
}

func TestInitIsNoopWhenEndpointUnset(t *testing.T) {
	t.Setenv(EnvOTLPEndpoint, "")
	t.Setenv(EnvOTLPTracesEndpoint, "")
	t.Setenv(EnvSDKDisabled, "")
	prev := Enabled()
	t.Cleanup(func() { enabled.Store(prev) })
	enabled.Store(false)

	shutdown, err := Init(context.Background(), "edap-test")
	if err != nil {
		t.Fatalf("Init with no endpoint returned error: %v", err)
	}
	if shutdown == nil {
		t.Fatal("Init returned a nil shutdown function")
	}
	if Enabled() {
		t.Fatal("Enabled() must stay false when no OTLP endpoint is configured")
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("no-op shutdown returned error: %v", err)
	}
}

func TestInitHonoursSDKDisabled(t *testing.T) {
	t.Setenv(EnvOTLPEndpoint, "http://127.0.0.1:4317")
	t.Setenv(EnvSDKDisabled, "true")
	prev := Enabled()
	t.Cleanup(func() { enabled.Store(prev) })
	enabled.Store(false)

	shutdown, err := Init(context.Background(), "edap-test")
	if err != nil {
		t.Fatalf("Init with OTEL_SDK_DISABLED=true returned error: %v", err)
	}
	if Enabled() {
		t.Fatal("OTEL_SDK_DISABLED=true must keep tracing disabled")
	}
	_ = shutdown(context.Background())
}

// A trace context carried in the request context must be serialized into a real
// Kafka record header named "traceparent" (W3C format), preserving unrelated
// headers and without touching any event payload.
func TestKafkaHeaderInjectExtractRoundTrip(t *testing.T) {
	_ = withRecordingTracer(t)

	parent := spanContext(t, testTraceID, testParent)
	ctx := trace.ContextWithSpanContext(context.Background(), parent)
	base := []kafka.Header{{Key: "content-type", Value: []byte("application/json")}}

	headers := InjectKafkaHeaders(ctx, base)

	got, count := headerValue(headers, HeaderTraceparent)
	want := "00-" + testTraceID + "-" + testParent + "-01"
	if count != 1 || got != want {
		t.Fatalf("traceparent header = %q (count %d), want %q", got, count, want)
	}
	if ct, n := headerValue(headers, "content-type"); n != 1 || ct != "application/json" {
		t.Fatalf("content-type header = %q (count %d), want application/json", ct, n)
	}
	// The caller's slice must not be mutated by Inject.
	if _, n := headerValue(base, HeaderTraceparent); n != 0 {
		t.Fatal("InjectKafkaHeaders mutated the caller's header slice")
	}

	extracted := ExtractKafkaHeaders(context.Background(), headers)
	sc := trace.SpanContextFromContext(extracted)
	if !sc.IsValid() {
		t.Fatal("ExtractKafkaHeaders produced no valid span context")
	}
	if sc.TraceID().String() != testTraceID {
		t.Errorf("extracted trace id = %s, want %s", sc.TraceID(), testTraceID)
	}
	if sc.SpanID().String() != testParent {
		t.Errorf("extracted span id = %s, want %s", sc.SpanID(), testParent)
	}
	if !sc.IsRemote() {
		t.Error("extracted span context must be marked remote")
	}
	if !sc.IsSampled() {
		t.Error("extracted span context must preserve the sampled flag")
	}
}

func TestInjectReplacesExistingTraceparent(t *testing.T) {
	_ = withRecordingTracer(t)

	ctx := trace.ContextWithSpanContext(context.Background(), spanContext(t, testTraceID, testParent))
	oldTrace := "11111111111111111111111111111111"
	base := []kafka.Header{
		{Key: HeaderTraceparent, Value: []byte("00-" + oldTrace + "-2222222222222222-01")},
		{Key: "x-custom", Value: []byte("keep")},
	}

	headers := InjectKafkaHeaders(ctx, base)

	got, count := headerValue(headers, HeaderTraceparent)
	if count != 1 {
		t.Fatalf("expected exactly one traceparent header, got %d", count)
	}
	want := "00-" + testTraceID + "-" + testParent + "-01"
	if got != want {
		t.Fatalf("traceparent = %q, want %q", got, want)
	}
	if v, n := headerValue(headers, "x-custom"); n != 1 || v != "keep" {
		t.Fatalf("x-custom header lost: %q (count %d)", v, n)
	}
}

func TestExtractWithoutTraceparentLeavesContextUnchanged(t *testing.T) {
	_ = withRecordingTracer(t)

	ctx := ExtractKafkaHeaders(context.Background(), []kafka.Header{
		{Key: "content-type", Value: []byte("application/json")},
	})
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		t.Fatalf("expected no span context, got trace %s span %s", sc.TraceID(), sc.SpanID())
	}
}

// When tracing is disabled the header helpers are a strict no-op: no
// traceparent is added to produced records and nothing is extracted.
func TestKafkaHeadersAreNoopWhenDisabled(t *testing.T) {
	prev := Enabled()
	t.Cleanup(func() { enabled.Store(prev) })
	enabled.Store(false)

	ctx := trace.ContextWithSpanContext(context.Background(), spanContext(t, testTraceID, testParent))
	base := []kafka.Header{{Key: "content-type", Value: []byte("application/json")}}
	headers := InjectKafkaHeaders(ctx, base)
	if _, n := headerValue(headers, HeaderTraceparent); n != 0 {
		t.Fatal("traceparent was injected while tracing is disabled")
	}
	if len(headers) != 1 || headers[0].Key != "content-type" {
		t.Fatalf("headers changed while tracing is disabled: %+v", headers)
	}

	extracted := ExtractKafkaHeaders(context.Background(), []kafka.Header{
		{Key: HeaderTraceparent, Value: []byte("00-" + testTraceID + "-" + testParent + "-01")},
	})
	if sc := trace.SpanContextFromContext(extracted); sc.IsValid() {
		t.Fatal("traceparent was extracted while tracing is disabled")
	}
}

// The core propagation contract for the aggregator (and executor): a consumer
// span must be parented to the traceparent found in the consumed record headers,
// and the W3C traceparent injected into the next produced record must reference
// that consumer span (same trace id, new span id). This is what chains
// gateway -> raw_events -> aggregator -> incidents -> ...
func TestConsumerSpanLinksParentAndPropagatesToNextProduce(t *testing.T) {
	exporter := withRecordingTracer(t)

	incoming := []kafka.Header{{Key: HeaderTraceparent, Value: []byte("00-" + testTraceID + "-" + testParent + "-01")}}
	ctx, span := StartConsumerSpan(context.Background(), "raw_events", "aggregator", 2, 17, incoming)
	span.SetAttributes(attribute.String("edap.test", "consumer"))
	span.End()

	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("expected 1 exported span, got %d", len(spans))
	}
	got := spans[0]
	if got.Name != "kafka.consume raw_events" {
		t.Errorf("span name = %q, want kafka.consume raw_events", got.Name)
	}
	if got.SpanKind != trace.SpanKindConsumer {
		t.Errorf("span kind = %v, want consumer", got.SpanKind)
	}
	if got.SpanContext.TraceID().String() != testTraceID {
		t.Errorf("consumer trace id = %s, want %s", got.SpanContext.TraceID(), testTraceID)
	}
	if got.Parent.SpanID().String() != testParent {
		t.Errorf("consumer parent span id = %s, want %s", got.Parent.SpanID(), testParent)
	}
	if got.Parent.TraceID().String() != testTraceID {
		t.Errorf("consumer parent trace id = %s, want %s", got.Parent.TraceID(), testTraceID)
	}
	if got.SpanContext.SpanID().String() == testParent {
		t.Error("consumer span reused the remote span id")
	}

	// Producer helper: it creates a producer span parented to the consumer span
	// in ctx, and the next hop's traceparent references that producer span
	// (same trace, new span id, never the remote parent).
	_, pspan, headers := StartProducerSpan(ctx, "incidents")
	pspan.End()
	out, count := headerValue(headers, HeaderTraceparent)
	spans = exporter.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("expected 2 exported spans, got %d", len(spans))
	}
	producer := spans[1]
	want := "00-" + testTraceID + "-" + producer.SpanContext.SpanID().String() + "-01"
	if count != 1 || out != want {
		t.Fatalf("produced traceparent = %q (count %d), want %q", out, count, want)
	}
	if producer.Name != "kafka.produce incidents" {
		t.Errorf("producer span name = %q", producer.Name)
	}
	if producer.Parent.SpanID() != got.SpanContext.SpanID() {
		t.Errorf("producer parent span = %s, want consumer span %s", producer.Parent.SpanID(), got.SpanContext.SpanID())
	}
}

func TestHTTPMiddlewareHonoursIncomingTraceparent(t *testing.T) {
	exporter := withRecordingTracer(t)

	handler := HTTPMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The handler's request context must carry the server span so a
		// Produce call inside it inherits the trace.
		if sc := trace.SpanContextFromContext(r.Context()); !sc.IsValid() || sc.TraceID().String() != testTraceID {
			t.Errorf("handler context trace = %s, want %s", sc.TraceID(), testTraceID)
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":1}`))
	}))

	req := httptest.NewRequest(http.MethodPost, "/webhook", nil)
	req.Header.Set(HeaderTraceparent, "00-"+testTraceID+"-"+testParent+"-01")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", rec.Code)
	}
	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("expected 1 exported span, got %d", len(spans))
	}
	got := spans[0]
	if got.Name != "POST /webhook" {
		t.Errorf("span name = %q, want POST /webhook", got.Name)
	}
	if got.SpanKind != trace.SpanKindServer {
		t.Errorf("span kind = %v, want server", got.SpanKind)
	}
	if got.SpanContext.TraceID().String() != testTraceID {
		t.Errorf("trace id = %s, want incoming %s", got.SpanContext.TraceID(), testTraceID)
	}
	if got.Parent.SpanID().String() != testParent {
		t.Errorf("parent span id = %s, want incoming %s", got.Parent.SpanID(), testParent)
	}
	if got.Status.Code != codes.Unset {
		t.Errorf("status code = %v, want unset for 202", got.Status.Code)
	}
}

func TestHTTPMiddlewareStartsRootAndMarks5xx(t *testing.T) {
	exporter := withRecordingTracer(t)

	handler := HTTPMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	req := httptest.NewRequest(http.MethodPost, "/webhook", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("expected 1 exported span, got %d", len(spans))
	}
	got := spans[0]
	// A root span has an invalid parent trace id and a fresh trace id.
	if got.Parent.TraceID().IsValid() {
		t.Errorf("expected root span (invalid parent trace), got parent trace %s", got.Parent.TraceID())
	}
	if got.SpanContext.TraceID().String() == testTraceID {
		t.Error("root span must not reuse the test trace id")
	}
	if got.Status.Code != codes.Error {
		t.Errorf("5xx status = %v, want Error", got.Status.Code)
	}
}

func TestHTTPMiddlewarePassesThroughWhenDisabled(t *testing.T) {
	prev := Enabled()
	t.Cleanup(func() { enabled.Store(prev) })
	enabled.Store(false)

	called := false
	handler := HTTPMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusNoContent)
	}))
	req := httptest.NewRequest(http.MethodPost, "/webhook", nil)
	req.Header.Set(HeaderTraceparent, "00-"+testTraceID+"-"+testParent+"-01")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if !called || rec.Code != http.StatusNoContent {
		t.Fatalf("pass-through failed: called=%v code=%d", called, rec.Code)
	}
}

func TestRouteNameIsLowCardinality(t *testing.T) {
	cases := map[string]string{
		"/webhook":                    "/webhook",
		"/actions/abc123/approve":     "/actions/{action_id}/approve",
		"/actions/abc123/reject":      "/actions/{action_id}/reject",
		"/actions/abc123":             "/actions/{action_id}",
		"/healthz":                    "/healthz",
	}
	for path, want := range cases {
		req := httptest.NewRequest(http.MethodPost, path, nil)
		if got := routeName(req); got != want {
			t.Errorf("routeName(%q) = %q, want %q", path, got, want)
		}
	}
}
