package executor

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/audit"
)

// testutilFloat reads a counter/gauge value in tests.
func testutilFloat(c prometheus.Collector) float64 {
	return testutil.ToFloat64(c)
}

// fakeClock returns a strictly increasing UTC time on each Now call so record
// timestamps are deterministic and ordered.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Date(2026, 12, 18, 15, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(time.Second)
	return c.t
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return raw
}

func fixtureMessage(t *testing.T, name string) ActionMessage {
	t.Helper()
	msg, err := ParseActionMessage(readFixture(t, name))
	if err != nil {
		t.Fatalf("parse fixture %s: %v", name, err)
	}
	return msg
}

func testMeta(partition int, offset int64) RecordMeta {
	return RecordMeta{Topic: "actions_test", Partition: partition, Offset: offset, GroupID: "executor_test"}
}

// countingExecutor wraps an Executor and counts Execute calls. It is
// thread-safe so it can prove at-most-once execution under concurrent approve
// calls and duplicate redelivery.
type countingExecutor struct {
	inner Executor
	calls atomic.Int64
	fail  error
}

func newCountingExecutor() *countingExecutor {
	return &countingExecutor{inner: NewSimulatedExecutor()}
}

func (e *countingExecutor) Execute(ctx context.Context, action ActionRecord) (ExecutionResult, error) {
	e.calls.Add(1)
	if e.fail != nil {
		return ExecutionResult{}, e.fail
	}
	return e.inner.Execute(ctx, action)
}

// testEnv wires a Service over a MemoryStore with a counting simulated
// executor and a deterministic clock. The same Service is used by the Kafka
// processor and the HTTP API, so state-machine tests exercise both paths.
type testEnv struct {
	t       *testing.T
	store   *MemoryStore
	exec    *countingExecutor
	metrics *Metrics
	svc     *Service
	clock   *fakeClock
}

func newTestEnv(t *testing.T, autoApprove bool) *testEnv {
	t.Helper()
	store := NewMemoryStore()
	exec := newCountingExecutor()
	m := NewMetrics()
	clock := newFakeClock()
	svc := NewService(store, exec, m, ServiceConfig{AutoApprove: autoApprove, Now: clock.Now}, discardLogger())
	return &testEnv{t: t, store: store, exec: exec, metrics: m, svc: svc, clock: clock}
}

func (e *testEnv) ingestFixture(name string, partition int, offset int64) IngestResult {
	e.t.Helper()
	raw := readFixture(e.t, name)
	res, err := e.svc.Ingest(context.Background(), fixtureMessage(e.t, name), raw, testMeta(partition, offset))
	if err != nil {
		e.t.Fatalf("ingest fixture %s: %v", name, err)
	}
	return res
}

func (e *testEnv) getAction(id string) ActionRecord {
	e.t.Helper()
	rec, err := e.svc.GetAction(context.Background(), id)
	if err != nil {
		e.t.Fatalf("get action %s: %v", id, err)
	}
	return rec
}

// auditForAction returns the audit trail of one action in chronological
// (oldest-first) order, which is easier to read in tests than the API's
// newest-first order.
func auditForAction(t *testing.T, store Store, actionID string) []audit.Event {
	t.Helper()
	events, err := store.ListAudit(context.Background(), audit.Filter{ActionID: actionID})
	if err != nil {
		t.Fatalf("list audit for action %s: %v", actionID, err)
	}
	for i, j := 0, len(events)-1; i < j; i, j = i+1, j-1 {
		events[i], events[j] = events[j], events[i]
	}
	return events
}

func auditNames(events []audit.Event) []string {
	names := make([]string, len(events))
	for i, ev := range events {
		names[i] = ev.Event
	}
	return names
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func boolPtr(b bool) *bool { return &b }

// detailInt extracts an integer from an audit Detail value. The in-memory
// store keeps Go ints, while Postgres JSONB returns numbers as float64 after
// decoding, so assertions on detail numbers must accept both.
func detailInt(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int64:
		return n, true
	case float64:
		return int64(n), true
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	default:
		return 0, false
	}
}

// transitionStrings renders transitions as "from->to" ("->proposed" for the
// creation transition) so tests can assert the exact lifecycle.
func transitionStrings(transitions []StateTransition) []string {
	out := make([]string, len(transitions))
	for i, tr := range transitions {
		out[i] = tr.From + "->" + tr.To
	}
	return out
}

// mutateFixture decodes the named fixture into a generic map, applies mutate,
// and marshals the result back to JSON. It is used to build invalid contract
// messages (deleting or corrupting one required field at a time).
func mutateFixture(t *testing.T, name string, mutate func(m map[string]any)) []byte {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(readFixture(t, name), &m); err != nil {
		t.Fatalf("decode fixture %s: %v", name, err)
	}
	mutate(m)
	out, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("encode mutated fixture %s: %v", name, err)
	}
	return out
}

func diagnosisOf(m map[string]any) map[string]any {
	return m["diagnosis"].(map[string]any)
}

// storeRecord builds a valid ActionRecord for direct Store-level tests (the
// Service normally builds these from an ingested message).
func storeRecord(t *testing.T, fixture string, state State, createdAt time.Time) ActionRecord {
	t.Helper()
	msg := fixtureMessage(t, fixture)
	return ActionRecord{
		ActionID:         msg.ActionID,
		IncidentID:       msg.IncidentID,
		IncidentType:     msg.IncidentType,
		Fingerprint:      msg.Fingerprint,
		State:            string(state),
		RequiresApproval: msg.EffectiveRequiresApproval(),
		ProposedActions:  msg.ProposedActions(),
		Message:          readFixture(t, fixture),
		Source:           SourceRef{Topic: "actions_test", Partition: 0, Offset: 1},
		CreatedAt:        createdAt,
		UpdatedAt:        createdAt,
	}
}

func agentOf(m map[string]any) map[string]any {
	return m["agent"].(map[string]any)
}
