package aggregate

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/metrics"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/model"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

type published struct {
	topic string
	key   string
	value []byte
}

// fakeProducer records published messages and can be told to fail the next N
// writes to a given topic.
type fakeProducer struct {
	mu        sync.Mutex
	messages  []published
	failures  map[string]int
	failError error
}

func newFakeProducer() *fakeProducer {
	return &fakeProducer{failures: map[string]int{}, failError: errors.New("kafka unavailable")}
}

func (p *fakeProducer) failNext(topic string, n int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.failures[topic] = n
}

func (p *fakeProducer) Produce(_ context.Context, topic, key string, value []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failures[topic] > 0 {
		p.failures[topic]--
		return p.failError
	}
	p.messages = append(p.messages, published{
		topic: topic,
		key:   key,
		value: append([]byte(nil), value...),
	})
	return nil
}

func (p *fakeProducer) byTopic(topic string) []published {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []published
	for _, m := range p.messages {
		if m.topic == topic {
			out = append(out, m)
		}
	}
	return out
}

// memoryStore is an in-memory Store that mimics the Redis marker semantics
// (presence of a key). It is only for processor unit tests.
type memoryStore struct {
	mu        sync.Mutex
	processed map[string]struct{}
	windows   map[string]struct{}

	// Failure counters make the next N calls to an operation fail, which is
	// how the retry paths around Redis are exercised.
	isProcessedFailures   int
	markProcessedFailures int
	isWindowFailures      int
	markWindowFailures    int
}

var errRedisUnavailable = errors.New("redis unavailable")

func newMemoryStore() *memoryStore {
	return &memoryStore{
		processed: map[string]struct{}{},
		windows:   map[string]struct{}{},
	}
}

func (s *memoryStore) IsProcessed(_ context.Context, eventID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.isProcessedFailures > 0 {
		s.isProcessedFailures--
		return false, errRedisUnavailable
	}
	_, ok := s.processed[eventID]
	return ok, nil
}

func (s *memoryStore) MarkProcessed(_ context.Context, eventID string, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.markProcessedFailures > 0 {
		s.markProcessedFailures--
		return errRedisUnavailable
	}
	s.processed[eventID] = struct{}{}
	return nil
}

func (s *memoryStore) IsWindowSeen(_ context.Context, fingerprint string, windowStart time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.isWindowFailures > 0 {
		s.isWindowFailures--
		return false, errRedisUnavailable
	}
	_, ok := s.windows[windowKey(fingerprint, windowStart)]
	return ok, nil
}

func (s *memoryStore) MarkWindowSeen(_ context.Context, fingerprint string, windowStart time.Time, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.markWindowFailures > 0 {
		s.markWindowFailures--
		return errRedisUnavailable
	}
	s.windows[windowKey(fingerprint, windowStart)] = struct{}{}
	return nil
}

func windowKey(fingerprint string, windowStart time.Time) string {
	return fingerprint + "|" + windowStart.UTC().Format(time.RFC3339)
}

func newEvent(t *testing.T, eventID, fingerprint string, occurredAt time.Time) []byte {
	t.Helper()
	ev := model.Event{
		SchemaVersion: model.SchemaVersion,
		EventID:       eventID,
		Source:        "alertmanager",
		Type:          "pod_pending",
		Severity:      "warning",
		Fingerprint:   fingerprint,
		OccurredAt:    occurredAt,
		TraceID:       eventID,
		Payload:       map[string]any{"alertname": "KubePodPendingFault"},
	}
	raw, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}
	return raw
}

func testConfig(window time.Duration) Config {
	return Config{
		IncidentsTopic: "incidents",
		DLQTopic:       "dead_letter",
		Window:         window,
		IdempotencyTTL: time.Hour,
		MaxAttempts:    3,
		BaseBackoff:    time.Millisecond,
	}
}

func testMeta() RecordMeta {
	return RecordMeta{Topic: "raw_events", Partition: 1, Offset: 99, GroupID: "aggregator"}
}

func TestHandleProducesIncidentOnce(t *testing.T) {
	m := metrics.New()
	store := newMemoryStore()
	producer := newFakeProducer()
	p := NewProcessor(testConfig(5*time.Minute), store, producer, m, discardLogger())

	raw := newEvent(t, "evt-1", "fp-a", time.Date(2026, 12, 19, 10, 7, 0, 0, time.UTC))
	if err := p.Handle(context.Background(), raw, testMeta()); err != nil {
		t.Fatalf("Handle: %v", err)
	}

	incidents := producer.byTopic("incidents")
	if len(incidents) != 1 {
		t.Fatalf("published %d incidents, want 1", len(incidents))
	}
	if incidents[0].key != "fp-a" {
		t.Errorf("incident key = %q, want fingerprint fp-a", incidents[0].key)
	}
	var inc model.Incident
	if err := json.Unmarshal(incidents[0].value, &inc); err != nil {
		t.Fatalf("unmarshal incident: %v", err)
	}
	if inc.Type != "pod_pending" || inc.Fingerprint != "fp-a" {
		t.Errorf("unexpected incident: %+v", inc)
	}
	if !inc.WindowStart.Equal(time.Date(2026, 12, 19, 10, 5, 0, 0, time.UTC)) {
		t.Errorf("window_start = %s, want 10:05", inc.WindowStart)
	}
	if got := testutil.ToFloat64(m.EventsProcessed.WithLabelValues(OutcomeProcessed)); got != 1 {
		t.Errorf("processed counter = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.IncidentsProduced); got != 1 {
		t.Errorf("incidents produced metric = %v, want 1", got)
	}
}

func TestHandleDuplicateEventIsSkipped(t *testing.T) {
	m := metrics.New()
	store := newMemoryStore()
	producer := newFakeProducer()
	p := NewProcessor(testConfig(5*time.Minute), store, producer, m, discardLogger())

	raw := newEvent(t, "evt-1", "fp-a", time.Date(2026, 12, 19, 10, 7, 0, 0, time.UTC))
	for i := 0; i < 2; i++ {
		if err := p.Handle(context.Background(), raw, testMeta()); err != nil {
			t.Fatalf("Handle attempt %d: %v", i, err)
		}
	}

	if got := len(producer.byTopic("incidents")); got != 1 {
		t.Fatalf("published %d incidents, want 1 (redelivery must be skipped)", got)
	}
	if got := testutil.ToFloat64(m.EventsProcessed.WithLabelValues(OutcomeDuplicate)); got != 1 {
		t.Errorf("duplicate counter = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.Retries); got != 0 {
		t.Errorf("retries = %v, want 0", got)
	}
}

func TestHandleSuppressesLaterEventsInSameWindow(t *testing.T) {
	m := metrics.New()
	store := newMemoryStore()
	producer := newFakeProducer()
	p := NewProcessor(testConfig(5*time.Minute), store, producer, m, discardLogger())

	base := time.Date(2026, 12, 19, 10, 5, 0, 0, time.UTC)
	events := []struct {
		id      string
		at      time.Time
		wantCnt int
	}{
		{"evt-1", base.Add(7 * time.Second), 1},  // first event of window -> incident
		{"evt-2", base.Add(90 * time.Second), 1}, // same window -> suppressed
		{"evt-3", base.Add(4 * time.Minute), 1},  // same window -> suppressed
		{"evt-4", base.Add(5 * time.Minute), 2},  // next window -> new incident
	}
	for _, e := range events {
		raw := newEvent(t, e.id, "fp-a", e.at)
		if err := p.Handle(context.Background(), raw, testMeta()); err != nil {
			t.Fatalf("Handle %s: %v", e.id, err)
		}
		if got := len(producer.byTopic("incidents")); got != e.wantCnt {
			t.Fatalf("after %s: published %d incidents, want %d", e.id, got, e.wantCnt)
		}
	}

	if got := testutil.ToFloat64(m.EventsProcessed.WithLabelValues(OutcomeSuppressed)); got != 2 {
		t.Errorf("suppressed counter = %v, want 2", got)
	}
	if got := len(producer.byTopic("dead_letter")); got != 0 {
		t.Errorf("suppressed events must not go to dead_letter, got %d", got)
	}

	// Summarized events are marked processed, so a redelivery of a suppressed
	// event is not counted again.
	raw := newEvent(t, "evt-2", "fp-a", base.Add(90*time.Second))
	if err := p.Handle(context.Background(), raw, testMeta()); err != nil {
		t.Fatalf("Handle redelivery: %v", err)
	}
	if got := testutil.ToFloat64(m.EventsProcessed.WithLabelValues(OutcomeSuppressed)); got != 2 {
		t.Errorf("suppressed counter after redelivery = %v, want 2", got)
	}
	if got := testutil.ToFloat64(m.EventsProcessed.WithLabelValues(OutcomeDuplicate)); got != 1 {
		t.Errorf("duplicate counter after redelivery = %v, want 1", got)
	}
}

func TestHandleAggregationDisabled(t *testing.T) {
	m := metrics.New()
	store := newMemoryStore()
	producer := newFakeProducer()
	p := NewProcessor(testConfig(0), store, producer, m, discardLogger())

	base := time.Date(2026, 12, 19, 10, 5, 0, 0, time.UTC)
	for i, id := range []string{"evt-1", "evt-2", "evt-3"} {
		raw := newEvent(t, id, "fp-a", base.Add(time.Duration(i)*time.Second))
		if err := p.Handle(context.Background(), raw, testMeta()); err != nil {
			t.Fatalf("Handle %s: %v", id, err)
		}
	}
	incidents := producer.byTopic("incidents")
	if len(incidents) != 3 {
		t.Fatalf("published %d incidents, want 3 when aggregation is disabled", len(incidents))
	}
	for _, msg := range incidents {
		var inc model.Incident
		if err := json.Unmarshal(msg.value, &inc); err != nil {
			t.Fatalf("unmarshal incident: %v", err)
		}
		if inc.WindowSeconds != 0 {
			t.Errorf("incident window_seconds = %d, want 0", inc.WindowSeconds)
		}
	}

	// Duplicate delivery is still suppressed by the event idempotency marker.
	raw := newEvent(t, "evt-1", "fp-a", base)
	if err := p.Handle(context.Background(), raw, testMeta()); err != nil {
		t.Fatalf("Handle duplicate: %v", err)
	}
	if got := len(producer.byTopic("incidents")); got != 3 {
		t.Errorf("duplicate delivery produced an extra incident: %d", got)
	}
}

func TestHandleRetriesThenSucceeds(t *testing.T) {
	m := metrics.New()
	store := newMemoryStore()
	producer := newFakeProducer()
	producer.failNext("incidents", 1)
	p := NewProcessor(testConfig(5*time.Minute), store, producer, m, discardLogger())

	raw := newEvent(t, "evt-1", "fp-a", time.Date(2026, 12, 19, 10, 7, 0, 0, time.UTC))
	if err := p.Handle(context.Background(), raw, testMeta()); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if got := len(producer.byTopic("incidents")); got != 1 {
		t.Fatalf("published %d incidents, want 1 after a retry", got)
	}
	if got := len(producer.byTopic("dead_letter")); got != 0 {
		t.Errorf("successful retry must not dead-letter, got %d", got)
	}
	if got := testutil.ToFloat64(m.Retries); got != 1 {
		t.Errorf("retry counter = %v, want 1", got)
	}
}

func TestHandleExhaustedRetriesDeadLetter(t *testing.T) {
	m := metrics.New()
	store := newMemoryStore()
	producer := newFakeProducer()
	producer.failNext("incidents", 10)
	cfg := testConfig(5 * time.Minute)
	cfg.MaxAttempts = 2
	p := NewProcessor(cfg, store, producer, m, discardLogger())

	raw := newEvent(t, "evt-1", "fp-a", time.Date(2026, 12, 19, 10, 7, 0, 0, time.UTC))
	if err := p.Handle(context.Background(), raw, testMeta()); err != nil {
		t.Fatalf("Handle: %v", err)
	}

	if got := len(producer.byTopic("incidents")); got != 0 {
		t.Fatalf("published %d incidents, want 0", got)
	}
	dlq := producer.byTopic("dead_letter")
	if len(dlq) != 1 {
		t.Fatalf("published %d dead letters, want 1", len(dlq))
	}
	if dlq[0].key != "fp-a" {
		t.Errorf("dead letter key = %q, want fp-a", dlq[0].key)
	}

	var dl model.DeadLetter
	if err := json.Unmarshal(dlq[0].value, &dl); err != nil {
		t.Fatalf("unmarshal dead letter: %v", err)
	}
	if dl.Attempts != 2 {
		t.Errorf("dead letter attempts = %d, want 2", dl.Attempts)
	}
	if dl.SourceTopic != "raw_events" || dl.Partition != 1 || dl.Offset != 99 {
		t.Errorf("dead letter source metadata lost: %+v", dl)
	}
	if dl.ConsumerGroup != "aggregator" {
		t.Errorf("consumer group = %q, want aggregator", dl.ConsumerGroup)
	}
	if dl.Error == "" {
		t.Error("dead letter error is empty")
	}
	if string(dl.Payload) != string(raw) {
		t.Error("dead letter does not preserve the original event payload")
	}

	if got := testutil.ToFloat64(m.DeadLettered); got != 1 {
		t.Errorf("dead letter metric = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.Retries); got != 1 {
		t.Errorf("retry metric = %v, want 1 (one retry before exhaustion)", got)
	}
	if got := testutil.ToFloat64(m.EventsProcessed.WithLabelValues(OutcomeProcessed)); got != 0 {
		t.Errorf("processed metric = %v, want 0", got)
	}

	// No idempotency or window marker may be set for a dead-lettered record.
	// If Kafka redelivers it later (or the operator replays it), it must be
	// processed rather than silently skipped.
	if done, _ := store.IsProcessed(context.Background(), "evt-1"); done {
		t.Error("dead-lettered event must not be marked processed")
	}
	if seen, _ := store.IsWindowSeen(context.Background(), "fp-a", time.Date(2026, 12, 19, 10, 5, 0, 0, time.UTC)); seen {
		t.Error("dead-lettered event must not mark its window")
	}
	producer.failNext("incidents", 0) // Kafka recovers before the replay
	if err := p.Handle(context.Background(), raw, testMeta()); err != nil {
		t.Fatalf("Handle after producer recovers: %v", err)
	}
	if got := len(producer.byTopic("incidents")); got != 1 {
		t.Errorf("replayed dead-lettered event should produce an incident, got %d", got)
	}
}

func TestHandlePoisonRecordGoesStraightToDLQ(t *testing.T) {
	m := metrics.New()
	store := newMemoryStore()
	producer := newFakeProducer()
	p := NewProcessor(testConfig(5*time.Minute), store, producer, m, discardLogger())

	raw := []byte("{definitely not json")
	if err := p.Handle(context.Background(), raw, testMeta()); err != nil {
		t.Fatalf("Handle: %v", err)
	}

	if got := len(producer.byTopic("incidents")); got != 0 {
		t.Errorf("published %d incidents, want 0", got)
	}
	dlq := producer.byTopic("dead_letter")
	if len(dlq) != 1 {
		t.Fatalf("published %d dead letters, want 1", len(dlq))
	}
	var dl model.DeadLetter
	if err := json.Unmarshal(dlq[0].value, &dl); err != nil {
		t.Fatalf("unmarshal dead letter: %v", err)
	}
	if dl.Attempts != 0 {
		t.Errorf("poison record attempts = %d, want 0 (no retries)", dl.Attempts)
	}
	if dl.RawPayload != string(raw) {
		t.Errorf("raw_payload = %q, want original bytes", dl.RawPayload)
	}
	if got := testutil.ToFloat64(m.Retries); got != 0 {
		t.Errorf("poison record must not retry, retries = %v", got)
	}
	if got := testutil.ToFloat64(m.DeadLettered); got != 1 {
		t.Errorf("dead letter metric = %v, want 1", got)
	}
}

func TestHandleMissingFieldsGoesToDLQ(t *testing.T) {
	m := metrics.New()
	store := newMemoryStore()
	producer := newFakeProducer()
	p := NewProcessor(testConfig(5*time.Minute), store, producer, m, discardLogger())

	raw := []byte(`{"schema_version":"1.0","event_id":"e1"}`)
	if err := p.Handle(context.Background(), raw, testMeta()); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if got := len(producer.byTopic("dead_letter")); got != 1 {
		t.Fatalf("published %d dead letters, want 1", got)
	}
	if got := len(producer.byTopic("incidents")); got != 0 {
		t.Errorf("invalid event must not produce an incident, got %d", got)
	}
}

func TestHandleDLQPublishFailureReturnsError(t *testing.T) {
	m := metrics.New()
	store := newMemoryStore()
	producer := newFakeProducer()
	producer.failNext("dead_letter", 1)
	p := NewProcessor(testConfig(5*time.Minute), store, producer, m, discardLogger())

	raw := []byte("{broken")
	if err := p.Handle(context.Background(), raw, testMeta()); err == nil {
		t.Fatal("expected an error when the dead-letter publish fails, so the offset is not committed")
	}
	if got := testutil.ToFloat64(m.DeadLettered); got != 0 {
		t.Errorf("dead letter metric = %v, want 0 when the publish failed", got)
	}
	// A retry of Handle must succeed now that the DLQ is reachable.
	if err := p.Handle(context.Background(), raw, testMeta()); err != nil {
		t.Fatalf("retry after DLQ recovery: %v", err)
	}
	if got := len(producer.byTopic("dead_letter")); got != 1 {
		t.Errorf("dead letters after recovery = %d, want 1", got)
	}
}

func TestHandleMarkProcessedFailureAfterEmitDeadLetters(t *testing.T) {
	m := metrics.New()
	store := newMemoryStore()
	store.markProcessedFailures = 100 // Redis keeps rejecting the processed marker
	producer := newFakeProducer()
	cfg := testConfig(5 * time.Minute)
	cfg.MaxAttempts = 2
	p := NewProcessor(cfg, store, producer, m, discardLogger())

	raw := newEvent(t, "evt-1", "fp-a", time.Date(2026, 12, 19, 10, 7, 0, 0, time.UTC))
	if err := p.Handle(context.Background(), raw, testMeta()); err != nil {
		t.Fatalf("Handle: %v", err)
	}

	// Attempt 1 emitted the incident and wrote the window marker, then failed
	// to write the processed marker. Attempt 2 sees the window marker and
	// fails to write the processed marker again, so retries are exhausted and
	// the record is dead-lettered even though its incident was emitted.
	if got := len(producer.byTopic("incidents")); got != 1 {
		t.Errorf("published %d incidents, want 1", got)
	}
	dlq := producer.byTopic("dead_letter")
	if len(dlq) != 1 {
		t.Fatalf("published %d dead letters, want 1", len(dlq))
	}
	var dl model.DeadLetter
	if err := json.Unmarshal(dlq[0].value, &dl); err != nil {
		t.Fatalf("unmarshal dead letter: %v", err)
	}
	if dl.Attempts != 2 {
		t.Errorf("dead letter attempts = %d, want 2", dl.Attempts)
	}
	if got := testutil.ToFloat64(m.Retries); got != 1 {
		t.Errorf("retry counter = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.DeadLettered); got != 1 {
		t.Errorf("dead letter metric = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.EventsProcessed.WithLabelValues(OutcomeSuppressed)); got != 0 {
		t.Errorf("suppressed counter = %v, want 0 (the second attempt errored, it was not settled)", got)
	}
}

func TestHandleMarkProcessedFailureAfterWindowMarkerSuppressesRetry(t *testing.T) {
	m := metrics.New()
	store := newMemoryStore()
	store.markProcessedFailures = 1 // one transient Redis failure
	producer := newFakeProducer()
	cfg := testConfig(5 * time.Minute)
	cfg.MaxAttempts = 2
	p := NewProcessor(cfg, store, producer, m, discardLogger())

	raw := newEvent(t, "evt-1", "fp-a", time.Date(2026, 12, 19, 10, 7, 0, 0, time.UTC))
	if err := p.Handle(context.Background(), raw, testMeta()); err != nil {
		t.Fatalf("Handle: %v", err)
	}

	// The incident was emitted on attempt 1; the retry sees the window marker
	// and settles as suppressed without emitting a second incident.
	if got := len(producer.byTopic("incidents")); got != 1 {
		t.Errorf("published %d incidents, want 1", got)
	}
	if got := len(producer.byTopic("dead_letter")); got != 0 {
		t.Errorf("published %d dead letters, want 0", got)
	}
	if got := testutil.ToFloat64(m.EventsProcessed.WithLabelValues(OutcomeSuppressed)); got != 1 {
		t.Errorf("suppressed counter = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.Retries); got != 1 {
		t.Errorf("retry counter = %v, want 1", got)
	}
}

func TestHandleMarkWindowSeenFailureReemitsSameIncidentID(t *testing.T) {
	m := metrics.New()
	store := newMemoryStore()
	store.markWindowFailures = 1
	producer := newFakeProducer()
	cfg := testConfig(5 * time.Minute)
	cfg.MaxAttempts = 2
	p := NewProcessor(cfg, store, producer, m, discardLogger())

	raw := newEvent(t, "evt-1", "fp-a", time.Date(2026, 12, 19, 10, 7, 0, 0, time.UTC))
	if err := p.Handle(context.Background(), raw, testMeta()); err != nil {
		t.Fatalf("Handle: %v", err)
	}

	// Attempt 1 emitted an incident but failed to write the window marker, so
	// attempt 2 emits the incident again. The two incidents carry the same
	// deterministic incident_id; downstream upserts on that ID.
	incidents := producer.byTopic("incidents")
	if len(incidents) != 2 {
		t.Fatalf("published %d incidents, want 2 (at-least-once duplicate with the same ID)", len(incidents))
	}
	var first, second model.Incident
	if err := json.Unmarshal(incidents[0].value, &first); err != nil {
		t.Fatalf("unmarshal first incident: %v", err)
	}
	if err := json.Unmarshal(incidents[1].value, &second); err != nil {
		t.Fatalf("unmarshal second incident: %v", err)
	}
	if first.IncidentID != second.IncidentID {
		t.Errorf("duplicate incidents have different IDs: %q vs %q", first.IncidentID, second.IncidentID)
	}
	if got := len(producer.byTopic("dead_letter")); got != 0 {
		t.Errorf("published %d dead letters, want 0", got)
	}
	if got := testutil.ToFloat64(m.Retries); got != 1 {
		t.Errorf("retry counter = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.EventsProcessed.WithLabelValues(OutcomeProcessed)); got != 1 {
		t.Errorf("processed counter = %v, want 1", got)
	}
}

func TestHandleStoreReadFailureIsRetried(t *testing.T) {
	m := metrics.New()
	store := newMemoryStore()
	store.isProcessedFailures = 1
	producer := newFakeProducer()
	cfg := testConfig(5 * time.Minute)
	cfg.MaxAttempts = 2
	p := NewProcessor(cfg, store, producer, m, discardLogger())

	raw := newEvent(t, "evt-1", "fp-a", time.Date(2026, 12, 19, 10, 7, 0, 0, time.UTC))
	if err := p.Handle(context.Background(), raw, testMeta()); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if got := len(producer.byTopic("incidents")); got != 1 {
		t.Errorf("published %d incidents, want 1", got)
	}
	if got := len(producer.byTopic("dead_letter")); got != 0 {
		t.Errorf("published %d dead letters, want 0", got)
	}
	if got := testutil.ToFloat64(m.Retries); got != 1 {
		t.Errorf("retry counter = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.EventsProcessed.WithLabelValues(OutcomeProcessed)); got != 1 {
		t.Errorf("processed counter = %v, want 1", got)
	}
}

func TestHandleWindowCheckFailureIsRetried(t *testing.T) {
	m := metrics.New()
	store := newMemoryStore()
	store.isWindowFailures = 1
	producer := newFakeProducer()
	cfg := testConfig(5 * time.Minute)
	cfg.MaxAttempts = 2
	p := NewProcessor(cfg, store, producer, m, discardLogger())

	raw := newEvent(t, "evt-1", "fp-a", time.Date(2026, 12, 19, 10, 7, 0, 0, time.UTC))
	if err := p.Handle(context.Background(), raw, testMeta()); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if got := len(producer.byTopic("incidents")); got != 1 {
		t.Errorf("published %d incidents, want 1", got)
	}
	if got := testutil.ToFloat64(m.Retries); got != 1 {
		t.Errorf("retry counter = %v, want 1", got)
	}
}

func TestHandleCancelledContext(t *testing.T) {
	m := metrics.New()
	store := newMemoryStore()
	producer := newFakeProducer()
	p := NewProcessor(testConfig(5*time.Minute), store, producer, m, discardLogger())

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	raw := newEvent(t, "evt-1", "fp-a", time.Now())
	if err := p.Handle(ctx, raw, testMeta()); !errors.Is(err, context.Canceled) {
		t.Fatalf("Handle with cancelled context = %v, want context.Canceled", err)
	}
	if got := len(producer.byTopic("incidents")) + len(producer.byTopic("dead_letter")); got != 0 {
		t.Errorf("cancelled context must not publish anything, published %d messages", got)
	}
}
