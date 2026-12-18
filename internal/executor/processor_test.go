package executor

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/model"
)

// fakeProducer records DLQ publishes and can be told to fail.
type fakeProducer struct {
	mu   sync.Mutex
	msgs []producedMessage
	err  error
}

type producedMessage struct {
	topic string
	key   string
	value []byte
}

func (p *fakeProducer) Produce(_ context.Context, topic, key string, value []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return p.err
	}
	p.msgs = append(p.msgs, producedMessage{topic: topic, key: key, value: append([]byte(nil), value...)})
	return nil
}

func (p *fakeProducer) messages() []producedMessage {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]producedMessage, len(p.msgs))
	copy(out, p.msgs)
	return out
}

// flakyIngestor fails the first N Ingest calls (or every call when failures is
// negative) before delegating to the real Service.
type flakyIngestor struct {
	inner    ActionIngestor
	failures int
	calls    atomic.Int64
}

func (f *flakyIngestor) Ingest(ctx context.Context, msg ActionMessage, raw []byte, meta RecordMeta) (IngestResult, error) {
	n := f.calls.Add(1)
	if f.failures < 0 || int(n) <= f.failures {
		return IngestResult{}, errors.New("transient ingest failure")
	}
	return f.inner.Ingest(ctx, msg, raw, meta)
}

// cancellingIngestor cancels the surrounding context and then fails, which
// simulates a shutdown arriving while the store call is in flight.
type cancellingIngestor struct {
	cancel context.CancelFunc
}

func (c *cancellingIngestor) Ingest(context.Context, ActionMessage, []byte, RecordMeta) (IngestResult, error) {
	c.cancel()
	return IngestResult{}, context.Canceled
}

func newProcessorEnv(t *testing.T, autoApprove bool, maxAttempts int) (*testEnv, *Processor, *fakeProducer) {
	t.Helper()
	env := newTestEnv(t, autoApprove)
	dlq := &fakeProducer{}
	proc := NewProcessor(ProcessorConfig{
		DLQTopic:    "dead_letter",
		MaxAttempts: maxAttempts,
		BaseBackoff: time.Millisecond,
	}, env.svc, dlq, env.metrics, discardLogger())
	// No real waiting in tests; retry counters still increment only after the
	// backoff hook returns nil.
	proc.sleep = func(ctx context.Context, _ time.Duration) error { return ctx.Err() }
	return env, proc, dlq
}

func TestHandleValidActionPersistsPending(t *testing.T) {
	env, proc, dlq := newProcessorEnv(t, false, 3)
	raw := readFixture(t, "action_pod_pending.json")

	if err := proc.Handle(context.Background(), raw, testMeta(1, 10)); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	rec := env.getAction("937a9058-e076-588e-8e65-27d72ef3dc7e")
	if rec.State != string(StatePendingApproval) {
		t.Errorf("state = %q, want pending_approval", rec.State)
	}
	if rec.Source != (SourceRef{Topic: "actions_test", Partition: 1, Offset: 10}) {
		t.Errorf("source = %+v", rec.Source)
	}
	if env.exec.calls.Load() != 0 {
		t.Errorf("executor calls = %d, want 0", env.exec.calls.Load())
	}
	if got := len(dlq.messages()); got != 0 {
		t.Errorf("DLQ messages = %d, want 0", got)
	}
	wantMetric(t, "retries_total", testutilFloat(env.metrics.Retries), 0)
	wantMetric(t, "dead_letters_total", testutilFloat(env.metrics.DeadLetters), 0)
	wantMetric(t, "duplicates_total", testutilFloat(env.metrics.DuplicatesTotal), 0)
}

func TestHandleDuplicateRedeliveryDoesNotExecuteTwice(t *testing.T) {
	env, proc, dlq := newProcessorEnv(t, false, 3)
	raw := readFixture(t, "action_pod_pending.json")
	actionID := "937a9058-e076-588e-8e65-27d72ef3dc7e"

	if err := proc.Handle(context.Background(), raw, testMeta(0, 1)); err != nil {
		t.Fatalf("first Handle: %v", err)
	}
	if _, err := env.svc.Approve(context.Background(), actionID, "alice", ""); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	executedAt := *env.getAction(actionID).ExecutedAt

	// The same message redelivered at a higher offset must be a no-op.
	if err := proc.Handle(context.Background(), raw, testMeta(0, 2)); err != nil {
		t.Fatalf("duplicate Handle: %v", err)
	}
	if env.exec.calls.Load() != 1 {
		t.Errorf("executor calls = %d, want 1", env.exec.calls.Load())
	}
	rec := env.getAction(actionID)
	if rec.State != string(StateExecuted) || rec.ExecutedAt == nil || !rec.ExecutedAt.Equal(executedAt) {
		t.Errorf("executed action changed on redelivery: state=%q executed_at=%v", rec.State, rec.ExecutedAt)
	}
	events := auditForAction(t, env.store, actionID)
	if got, want := auditNames(events), []string{
		"proposed", "pending_approval", "approved", "executed", "duplicate_delivery",
	}; !equalStrings(got, want) {
		t.Errorf("audit events = %v, want %v", got, want)
	}
	if got := len(dlq.messages()); got != 0 {
		t.Errorf("DLQ messages = %d, want 0 (a duplicate is not a failure)", got)
	}
	wantMetric(t, "duplicates_total", testutilFloat(env.metrics.DuplicatesTotal), 1)
	wantMetric(t, "actions_total{pending_approval}", testutilFloat(env.metrics.ActionsTotal.WithLabelValues("pending_approval")), 1)
	wantMetric(t, "executions_total{executed}", testutilFloat(env.metrics.ExecutionsTotal.WithLabelValues("executed")), 1)
}

func TestHandleAutoApproveModeExecutes(t *testing.T) {
	env, proc, dlq := newProcessorEnv(t, true, 3)
	raw := readFixture(t, "action_pod_pending.json")

	if err := proc.Handle(context.Background(), raw, testMeta(0, 1)); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	rec := env.getAction("937a9058-e076-588e-8e65-27d72ef3dc7e")
	if rec.State != string(StateExecuted) {
		t.Errorf("state = %q, want executed", rec.State)
	}
	if rec.ApprovalSource != ApprovalSourceAuto || !rec.AutoApproved {
		t.Errorf("ApprovalSource/AutoApproved = %q/%v", rec.ApprovalSource, rec.AutoApproved)
	}
	if env.exec.calls.Load() != 1 {
		t.Errorf("executor calls = %d, want 1", env.exec.calls.Load())
	}
	if got := len(dlq.messages()); got != 0 {
		t.Errorf("DLQ messages = %d, want 0", got)
	}
}

func TestHandlePoisonGoesToDLQ(t *testing.T) {
	env, proc, dlq := newProcessorEnv(t, false, 3)
	raw := []byte(`{"schema_version":"1.0","action_id":"only-an-id"}`)
	meta := RecordMeta{Topic: "actions_test", Partition: 2, Offset: 9, GroupID: "executor_test"}

	if err := proc.Handle(context.Background(), raw, meta); err != nil {
		t.Fatalf("Handle poison: %v", err)
	}
	msgs := dlq.messages()
	if len(msgs) != 1 {
		t.Fatalf("DLQ messages = %d, want 1", len(msgs))
	}
	if msgs[0].topic != "dead_letter" {
		t.Errorf("DLQ topic = %q, want dead_letter", msgs[0].topic)
	}
	if msgs[0].key != "" {
		t.Errorf("DLQ key = %q, want empty for an unparseable/unidentified record", msgs[0].key)
	}

	// The envelope is the same model.DeadLetter contract the aggregator writes.
	var dl model.DeadLetter
	if err := json.Unmarshal(msgs[0].value, &dl); err != nil {
		t.Fatalf("decode DLQ envelope: %v", err)
	}
	if dl.SchemaVersion != model.SchemaVersion {
		t.Errorf("schema_version = %q", dl.SchemaVersion)
	}
	if dl.SourceTopic != "actions_test" || dl.Partition != 2 || dl.Offset != 9 || dl.ConsumerGroup != "executor_test" {
		t.Errorf("source metadata = %q/%d/%d/%q", dl.SourceTopic, dl.Partition, dl.Offset, dl.ConsumerGroup)
	}
	if dl.Attempts != 0 {
		t.Errorf("attempts = %d, want 0 for a poison record", dl.Attempts)
	}
	if !strings.Contains(dl.Error, "invalid action") {
		t.Errorf("error = %q, want an invalid-action reason", dl.Error)
	}
	if string(dl.Payload) != string(raw) {
		t.Errorf("payload = %s, want the original record", dl.Payload)
	}
	if dl.FailedAt.IsZero() {
		t.Error("failed_at is zero")
	}

	// Nothing was persisted and nothing was executed.
	actions, err := env.store.ListActions(context.Background(), ListFilter{})
	if err != nil || len(actions) != 0 {
		t.Errorf("actions after poison = %d, %v; want 0", len(actions), err)
	}
	if env.exec.calls.Load() != 0 {
		t.Errorf("executor calls = %d, want 0", env.exec.calls.Load())
	}
	wantMetric(t, "dead_letters_total", testutilFloat(env.metrics.DeadLetters), 1)
	wantMetric(t, "retries_total", testutilFloat(env.metrics.Retries), 0)
}

func TestHandleInvalidJSONGoesToDLQWithRawPayload(t *testing.T) {
	env, proc, dlq := newProcessorEnv(t, false, 3)
	raw := []byte(`{"action_id": `)

	if err := proc.Handle(context.Background(), raw, testMeta(0, 4)); err != nil {
		t.Fatalf("Handle invalid JSON: %v", err)
	}
	msgs := dlq.messages()
	if len(msgs) != 1 {
		t.Fatalf("DLQ messages = %d, want 1", len(msgs))
	}
	var dl model.DeadLetter
	if err := json.Unmarshal(msgs[0].value, &dl); err != nil {
		t.Fatalf("decode DLQ envelope: %v", err)
	}
	if dl.Attempts != 0 || dl.RawPayload != string(raw) || len(dl.Payload) != 0 {
		t.Errorf("envelope = attempts:%d raw_payload:%q payload:%q", dl.Attempts, dl.RawPayload, dl.Payload)
	}
	if env.exec.calls.Load() != 0 {
		t.Errorf("executor calls = %d, want 0", env.exec.calls.Load())
	}
}

func TestHandleTransientFailureRetriesThenSucceeds(t *testing.T) {
	env := newTestEnv(t, false)
	flaky := &flakyIngestor{inner: env.svc, failures: 2}
	dlq := &fakeProducer{}
	proc := NewProcessor(ProcessorConfig{DLQTopic: "dead_letter", MaxAttempts: 3, BaseBackoff: time.Millisecond}, flaky, dlq, env.metrics, discardLogger())
	proc.sleep = func(ctx context.Context, _ time.Duration) error { return ctx.Err() }

	if err := proc.Handle(context.Background(), readFixture(t, "action_pod_pending.json"), testMeta(0, 1)); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if got := flaky.calls.Load(); got != 3 {
		t.Errorf("ingest calls = %d, want 3 (2 failures + success)", got)
	}
	if got := len(dlq.messages()); got != 0 {
		t.Errorf("DLQ messages = %d, want 0 after a successful retry", got)
	}
	if rec := env.getAction("937a9058-e076-588e-8e65-27d72ef3dc7e"); rec.State != string(StatePendingApproval) {
		t.Errorf("state = %q, want pending_approval", rec.State)
	}
	wantMetric(t, "retries_total", testutilFloat(env.metrics.Retries), 2)
	wantMetric(t, "dead_letters_total", testutilFloat(env.metrics.DeadLetters), 0)
	wantMetric(t, "actions_total{proposed}", testutilFloat(env.metrics.ActionsTotal.WithLabelValues("proposed")), 1)
}

func TestHandleTransientFailureExhaustedDeadLetters(t *testing.T) {
	env := newTestEnv(t, false)
	flaky := &flakyIngestor{inner: env.svc, failures: -1}
	dlq := &fakeProducer{}
	proc := NewProcessor(ProcessorConfig{DLQTopic: "dead_letter", MaxAttempts: 3, BaseBackoff: time.Millisecond}, flaky, dlq, env.metrics, discardLogger())
	proc.sleep = func(ctx context.Context, _ time.Duration) error { return ctx.Err() }

	if err := proc.Handle(context.Background(), readFixture(t, "action_pod_pending.json"), testMeta(0, 7)); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if got := flaky.calls.Load(); got != 3 {
		t.Errorf("ingest calls = %d, want 3 (bounded retries)", got)
	}
	msgs := dlq.messages()
	if len(msgs) != 1 {
		t.Fatalf("DLQ messages = %d, want 1", len(msgs))
	}
	// Valid message: DLQ key is the incident id (the same key the producer uses).
	if msgs[0].key != "02fd8bcd-6505-5a6a-a214-ddefff2c196a" {
		t.Errorf("DLQ key = %q, want incident id", msgs[0].key)
	}
	var dl model.DeadLetter
	if err := json.Unmarshal(msgs[0].value, &dl); err != nil {
		t.Fatalf("decode DLQ envelope: %v", err)
	}
	if dl.Attempts != 3 || !strings.Contains(dl.Error, "transient ingest failure") {
		t.Errorf("envelope attempts/error = %d/%q", dl.Attempts, dl.Error)
	}
	if dl.Key != "02fd8bcd-6505-5a6a-a214-ddefff2c196a" {
		t.Errorf("envelope key = %q", dl.Key)
	}
	if dl.SourceTopic != "actions_test" || dl.Offset != 7 || dl.ConsumerGroup != "executor_test" {
		t.Errorf("envelope source = %q/%d/%q", dl.SourceTopic, dl.Offset, dl.ConsumerGroup)
	}
	if len(dl.Payload) == 0 {
		t.Error("envelope payload is empty; the original message must be preserved")
	}

	actions, err := env.store.ListActions(context.Background(), ListFilter{})
	if err != nil || len(actions) != 0 {
		t.Errorf("actions after exhausted retries = %d, %v; want 0", len(actions), err)
	}
	wantMetric(t, "retries_total", testutilFloat(env.metrics.Retries), 2)
	wantMetric(t, "dead_letters_total", testutilFloat(env.metrics.DeadLetters), 1)
}

func TestHandleDLQFailureReturnsError(t *testing.T) {
	t.Run("poison", func(t *testing.T) {
		env, proc, dlq := newProcessorEnv(t, false, 3)
		dlq.err = errors.New("kafka unavailable")
		err := proc.Handle(context.Background(), []byte(`{"bad":`), testMeta(0, 1))
		if err == nil || !strings.Contains(err.Error(), "produce dead letter") {
			t.Errorf("Handle error = %v, want a dead-letter produce error", err)
		}
		wantMetric(t, "dead_letters_total", testutilFloat(env.metrics.DeadLetters), 0)
	})

	t.Run("exhausted retries", func(t *testing.T) {
		env := newTestEnv(t, false)
		flaky := &flakyIngestor{inner: env.svc, failures: -1}
		dlq := &fakeProducer{err: errors.New("kafka unavailable")}
		proc := NewProcessor(ProcessorConfig{DLQTopic: "dead_letter", MaxAttempts: 2, BaseBackoff: time.Millisecond}, flaky, dlq, env.metrics, discardLogger())
		proc.sleep = func(ctx context.Context, _ time.Duration) error { return ctx.Err() }

		err := proc.Handle(context.Background(), readFixture(t, "action_pod_pending.json"), testMeta(0, 1))
		if err == nil || !strings.Contains(err.Error(), "produce dead letter") {
			t.Errorf("Handle error = %v, want a dead-letter produce error", err)
		}
		if got := flaky.calls.Load(); got != 2 {
			t.Errorf("ingest calls = %d, want 2", got)
		}
		wantMetric(t, "dead_letters_total", testutilFloat(env.metrics.DeadLetters), 0)
	})
}

func TestHandleCancelledDuringBackoffDoesNotDeadLetter(t *testing.T) {
	env := newTestEnv(t, false)
	flaky := &flakyIngestor{inner: env.svc, failures: -1}
	dlq := &fakeProducer{}
	proc := NewProcessor(ProcessorConfig{DLQTopic: "dead_letter", MaxAttempts: 3, BaseBackoff: time.Millisecond}, flaky, dlq, env.metrics, discardLogger())

	ctx, cancel := context.WithCancel(context.Background())
	proc.sleep = func(ctx context.Context, _ time.Duration) error {
		cancel()
		return ctx.Err()
	}

	err := proc.Handle(ctx, readFixture(t, "action_pod_pending.json"), testMeta(0, 1))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Handle error = %v, want context.Canceled", err)
	}
	if got := flaky.calls.Load(); got != 1 {
		t.Errorf("ingest calls = %d, want 1 (cancelled during backoff)", got)
	}
	if got := len(dlq.messages()); got != 0 {
		t.Errorf("DLQ messages = %d, want 0 (cancellation is not a poison/exhausted record)", got)
	}
	wantMetric(t, "retries_total", testutilFloat(env.metrics.Retries), 0)
	wantMetric(t, "dead_letters_total", testutilFloat(env.metrics.DeadLetters), 0)
}

func TestHandleAlreadyCancelledContext(t *testing.T) {
	env, proc, dlq := newProcessorEnv(t, false, 3)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := proc.Handle(ctx, readFixture(t, "action_pod_pending.json"), testMeta(0, 1))
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Handle error = %v, want context.Canceled", err)
	}
	if got := len(dlq.messages()); got != 0 {
		t.Errorf("DLQ messages = %d, want 0", got)
	}
	if actions, _ := env.store.ListActions(context.Background(), ListFilter{}); len(actions) != 0 {
		t.Errorf("actions persisted despite cancelled context: %d", len(actions))
	}
}

func TestHandleIngestCancellationDoesNotDeadLetter(t *testing.T) {
	env := newTestEnv(t, false)
	dlq := &fakeProducer{}
	ctx, cancel := context.WithCancel(context.Background())
	proc := NewProcessor(ProcessorConfig{DLQTopic: "dead_letter", MaxAttempts: 3, BaseBackoff: time.Millisecond}, &cancellingIngestor{cancel: cancel}, dlq, env.metrics, discardLogger())
	proc.sleep = func(ctx context.Context, _ time.Duration) error { return ctx.Err() }

	err := proc.Handle(ctx, readFixture(t, "action_pod_pending.json"), testMeta(0, 1))
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Handle error = %v, want context.Canceled", err)
	}
	if got := len(dlq.messages()); got != 0 {
		t.Errorf("DLQ messages = %d, want 0", got)
	}
	wantMetric(t, "retries_total", testutilFloat(env.metrics.Retries), 0)
}

func TestProcessorDefaults(t *testing.T) {
	proc := NewProcessor(ProcessorConfig{}, &flakyIngestor{inner: NewService(NewMemoryStore(), nil, nil, ServiceConfig{}, nil)}, nil, nil, nil)
	if proc.cfg.DLQTopic != "dead_letter" {
		t.Errorf("default DLQ topic = %q, want dead_letter", proc.cfg.DLQTopic)
	}
	if proc.cfg.MaxAttempts != 1 {
		t.Errorf("default MaxAttempts = %d, want 1", proc.cfg.MaxAttempts)
	}
	if proc.cfg.BaseBackoff != 200*time.Millisecond {
		t.Errorf("default BaseBackoff = %v, want 200ms", proc.cfg.BaseBackoff)
	}
	if proc.metrics == nil || proc.logger == nil || proc.dlq != nil {
		t.Errorf("defaults wrong: metrics=%v logger=%v dlq=%v", proc.metrics, proc.logger, proc.dlq)
	}

	// With no DLQ producer configured, dead-lettering must return an error so
	// the consumer does not commit (the record is never silently dropped).
	err := proc.Handle(context.Background(), []byte(`{"bad":`), testMeta(0, 1))
	if err == nil || !strings.Contains(err.Error(), "no dead-letter producer") {
		t.Errorf("Handle without DLQ producer error = %v", err)
	}
}
