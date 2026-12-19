package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/audit"
)

// MemoryStore is the in-memory Store used by unit tests (and available as a
// fallback when no Postgres is configured). It has exactly the same
// transactional semantics the Service relies on: WithTx holds one lock, so
// transactions are serialized, and a failed transaction restores a snapshot.
//
// It is not durable and must not be used for real runs.
type MemoryStore struct {
	mu          sync.Mutex
	actions     map[string]ActionRecord
	audit       []audit.Event
	nextAuditID int64
}

// NewMemoryStore returns an empty in-memory store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		actions:     make(map[string]ActionRecord),
		nextAuditID: 1,
	}
}

// Ping implements Store.
func (m *MemoryStore) Ping(ctx context.Context) error {
	return ctx.Err()
}

// Close implements Store; it is a no-op for the in-memory store.
func (m *MemoryStore) Close() error { return nil }

// WithTx runs fn while holding the store lock. On error the actions, audit
// trail and audit ID sequence are restored to their pre-transaction state.
func (m *MemoryStore) WithTx(ctx context.Context, fn func(tx Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	snapshotActions := make(map[string]ActionRecord, len(m.actions))
	for id, rec := range m.actions {
		snapshotActions[id] = cloneAction(rec)
	}
	snapshotAudit := make([]audit.Event, len(m.audit))
	for i, ev := range m.audit {
		snapshotAudit[i] = cloneAudit(ev)
	}
	snapshotNextID := m.nextAuditID

	if err := fn(&memoryTx{store: m}); err != nil {
		m.actions = snapshotActions
		m.audit = snapshotAudit
		m.nextAuditID = snapshotNextID
		return err
	}
	return nil
}

// GetAction implements Store.
func (m *MemoryStore) GetAction(_ context.Context, actionID string) (ActionRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.actions[actionID]
	if !ok {
		return ActionRecord{}, ErrNotFound
	}
	return cloneAction(rec), nil
}

// ListActions implements Store: newest-first by created_at, action_id ascending
// as the tie-breaker. Limit <= 0 means no limit.
func (m *MemoryStore) ListActions(_ context.Context, filter ListFilter) ([]ActionRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	out := make([]ActionRecord, 0, len(m.actions))
	for _, rec := range m.actions {
		if filter.State != "" && rec.State != filter.State {
			continue
		}
		out = append(out, cloneAction(rec))
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.After(out[j].CreatedAt)
		}
		return out[i].ActionID < out[j].ActionID
	})
	if filter.Limit > 0 && len(out) > filter.Limit {
		out = out[:filter.Limit]
	}
	return out, nil
}

// ListAudit implements Store: newest-first by ID (the append order). Limit <= 0
// means no limit.
func (m *MemoryStore) ListAudit(_ context.Context, filter audit.Filter) ([]audit.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	out := make([]audit.Event, 0, len(m.audit))
	for _, ev := range m.audit {
		if filter.ActionID != "" && ev.ActionID != filter.ActionID {
			continue
		}
		if filter.Event != "" && ev.Event != filter.Event {
			continue
		}
		out = append(out, cloneAudit(ev))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID > out[j].ID })
	if filter.Limit > 0 && len(out) > filter.Limit {
		out = out[:filter.Limit]
	}
	return out, nil
}

// CountByState implements Store.
func (m *MemoryStore) CountByState(_ context.Context) (map[State]int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	counts := make(map[State]int64, len(States))
	for _, rec := range m.actions {
		counts[State(rec.State)]++
	}
	return counts, nil
}

// memoryTx is the Tx view over a locked MemoryStore.
type memoryTx struct {
	store *MemoryStore
}

func (t *memoryTx) GetAction(_ context.Context, actionID string) (ActionRecord, error) {
	rec, ok := t.store.actions[actionID]
	if !ok {
		return ActionRecord{}, ErrNotFound
	}
	return cloneAction(rec), nil
}

func (t *memoryTx) InsertAction(_ context.Context, rec ActionRecord) (bool, error) {
	if len(rec.Message) == 0 {
		return false, fmt.Errorf("action %s has an empty message payload", rec.ActionID)
	}
	if _, exists := t.store.actions[rec.ActionID]; exists {
		return false, nil
	}
	t.store.actions[rec.ActionID] = cloneAction(rec)
	return true, nil
}

func (t *memoryTx) UpdateAction(_ context.Context, rec ActionRecord) error {
	if _, exists := t.store.actions[rec.ActionID]; !exists {
		return ErrNotFound
	}
	t.store.actions[rec.ActionID] = cloneAction(rec)
	return nil
}

func (t *memoryTx) AppendAudit(_ context.Context, events ...audit.Event) error {
	for _, ev := range events {
		ev.ID = t.store.nextAuditID
		t.store.nextAuditID++
		t.store.audit = append(t.store.audit, cloneAudit(ev))
	}
	return nil
}

// cloneAction deep-copies the mutable parts of an action record.
func cloneAction(rec ActionRecord) ActionRecord {
	out := rec
	if rec.ProposedActions != nil {
		out.ProposedActions = make([]ProposedAction, len(rec.ProposedActions))
		for i := range rec.ProposedActions {
			out.ProposedActions[i] = rec.ProposedActions[i].clone()
		}
	} else {
		out.ProposedActions = []ProposedAction{}
	}
	if rec.Message != nil {
		out.Message = append(json.RawMessage(nil), rec.Message...)
	}
	if rec.Execution != nil {
		exec := *rec.Execution
		if rec.Execution.Actions != nil {
			exec.Actions = append([]SimulatedStep(nil), rec.Execution.Actions...)
		} else {
			exec.Actions = []SimulatedStep{}
		}
		exec.Verification = cloneVerification(rec.Execution.Verification)
		out.Execution = &exec
	}
	out.Verification = cloneVerification(rec.Verification)
	if out.Verification == nil && out.Execution != nil {
		out.Verification = cloneVerification(out.Execution.Verification)
	}
	if out.ExecutionMode == "" && out.Execution != nil {
		out.ExecutionMode = out.Execution.ExecutionMode
	}
	out.ApprovedAt = cloneTime(rec.ApprovedAt)
	out.RejectedAt = cloneTime(rec.RejectedAt)
	out.ExecutedAt = cloneTime(rec.ExecutedAt)
	out.FailedAt = cloneTime(rec.FailedAt)
	return out
}

// cloneVerification deep-copies a verification result (nil-safe).
func cloneVerification(v *VerificationResult) *VerificationResult {
	if v == nil {
		return nil
	}
	out := *v
	if v.Checks != nil {
		out.Checks = append([]VerificationCheck(nil), v.Checks...)
	} else {
		out.Checks = nil
	}
	out.VerifiedAt = cloneTime(v.VerifiedAt)
	return &out
}

func cloneAudit(ev audit.Event) audit.Event {
	out := ev
	if ev.Detail != nil {
		out.Detail = make(map[string]any, len(ev.Detail))
		for k, v := range ev.Detail {
			out.Detail[k] = v
		}
	}
	return out
}

func cloneTime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := *t
	return &v
}
