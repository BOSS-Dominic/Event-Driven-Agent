package executor

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/audit"
)

func TestMemoryStoreInsertAndGet(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()
	now := time.Date(2026, 12, 18, 16, 0, 0, 0, time.UTC)
	rec := storeRecord(t, "action_pod_pending.json", StatePendingApproval, now)

	created, err := insertRecord(t, store, rec)
	if err != nil || !created {
		t.Fatalf("first insert = %v, %v; want true, nil", created, err)
	}
	created, err = insertRecord(t, store, rec)
	if err != nil || created {
		t.Fatalf("second insert = %v, %v; want false, nil (duplicate action_id)", created, err)
	}

	got, err := store.GetAction(ctx, rec.ActionID)
	if err != nil {
		t.Fatalf("GetAction: %v", err)
	}
	if got.ActionID != rec.ActionID || got.State != string(StatePendingApproval) {
		t.Errorf("GetAction = %+v", got)
	}
	if len(got.ProposedActions) != 2 {
		t.Errorf("ProposedActions = %d, want 2 (derived from the stored message)", len(got.ProposedActions))
	}
	if _, err := store.GetAction(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Errorf("GetAction missing error = %v, want ErrNotFound", err)
	}
}

func TestMemoryStoreUpdateMissingReturnsNotFound(t *testing.T) {
	store := NewMemoryStore()
	err := store.WithTx(context.Background(), func(tx Tx) error {
		return tx.UpdateAction(context.Background(), ActionRecord{ActionID: "missing"})
	})
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("UpdateAction missing error = %v, want ErrNotFound", err)
	}
}

func TestMemoryStoreInsertEmptyPayloadRejected(t *testing.T) {
	store := NewMemoryStore()
	rec := storeRecord(t, "action_pod_pending.json", StateProposed, time.Now().UTC())
	rec.Message = nil
	if _, err := insertRecord(t, store, rec); err == nil {
		t.Error("insert with empty payload succeeded, want error")
	}
}

func TestMemoryStoreRollbackIsAtomic(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()
	now := time.Date(2026, 12, 18, 16, 0, 0, 0, time.UTC)
	rec := storeRecord(t, "action_pod_pending.json", StatePendingApproval, now)

	boom := errors.New("boom")
	err := store.WithTx(ctx, func(tx Tx) error {
		created, err := tx.InsertAction(ctx, rec)
		if err != nil {
			return err
		}
		if !created {
			t.Fatal("insert was not created")
		}
		if err := tx.AppendAudit(ctx, audit.Event{
			ActionID: rec.ActionID, IncidentID: rec.IncidentID, Event: audit.EventProposed,
			Actor: audit.ActorSystem, ToState: string(StateProposed), CreatedAt: now,
		}); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("WithTx error = %v, want boom", err)
	}

	if _, err := store.GetAction(ctx, rec.ActionID); !errors.Is(err, ErrNotFound) {
		t.Errorf("action survived a rolled-back transaction: %v", err)
	}
	events, err := store.ListAudit(ctx, audit.Filter{})
	if err != nil {
		t.Fatalf("ListAudit: %v", err)
	}
	if len(events) != 0 {
		t.Errorf("audit events survived rollback: %+v", events)
	}

	// The audit ID sequence is restored too: the next committed event gets ID 1.
	if err := store.WithTx(ctx, func(tx Tx) error {
		if _, err := tx.InsertAction(ctx, rec); err != nil {
			return err
		}
		return tx.AppendAudit(ctx, audit.Event{
			ActionID: rec.ActionID, IncidentID: rec.IncidentID, Event: audit.EventProposed,
			Actor: audit.ActorSystem, ToState: string(StateProposed), CreatedAt: now,
		})
	}); err != nil {
		t.Fatalf("second transaction: %v", err)
	}
	events, err = store.ListAudit(ctx, audit.Filter{})
	if err != nil {
		t.Fatalf("ListAudit: %v", err)
	}
	if len(events) != 1 || events[0].ID != 1 {
		t.Errorf("post-rollback audit = %+v, want one event with ID 1", events)
	}
}

func TestMemoryStoreReturnsDefensiveCopies(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()
	now := time.Date(2026, 12, 18, 16, 0, 0, 0, time.UTC)
	rec := storeRecord(t, "action_pod_pending.json", StatePendingApproval, now)
	rec.ApprovedAt = &now
	rec.Execution = &ExecutionResult{Simulated: true, Summary: "s", Actions: []SimulatedStep{{Index: 0, Action: "a", Result: "r"}}}
	if _, err := insertRecord(t, store, rec); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if err := store.WithTx(ctx, func(tx Tx) error {
		return tx.AppendAudit(ctx, audit.Event{
			ActionID: rec.ActionID, Event: audit.EventProposed, Actor: audit.ActorSystem,
			Detail: map[string]any{"k": "v"}, CreatedAt: now,
		})
	}); err != nil {
		t.Fatalf("append audit: %v", err)
	}

	got, err := store.GetAction(ctx, rec.ActionID)
	if err != nil {
		t.Fatalf("GetAction: %v", err)
	}
	// Mutate everything the caller can reach on the returned record; the store
	// must not see any of it.
	got.ProposedActions[0].Action = "tampered"
	got.Message[0] = 'X'
	got.Execution.Summary = "tampered"
	got.Execution.Actions[0].Result = "tampered"
	*got.ApprovedAt = time.Unix(0, 0).UTC()

	stored, err := store.GetAction(ctx, rec.ActionID)
	if err != nil {
		t.Fatalf("GetAction: %v", err)
	}
	if stored.ProposedActions[0].Action == "tampered" {
		t.Error("ProposedActions slice was shared with the caller")
	}
	if stored.Message[0] == 'X' {
		t.Error("Message bytes were shared with the caller")
	}
	if stored.Execution.Summary == "tampered" || stored.Execution.Actions[0].Result == "tampered" {
		t.Error("Execution was shared with the caller")
	}
	if stored.ApprovedAt.Equal(time.Unix(0, 0).UTC()) {
		t.Error("ApprovedAt pointer was shared with the caller")
	}

	// ListActions also returns copies.
	list, err := store.ListActions(ctx, ListFilter{})
	if err != nil || len(list) != 1 {
		t.Fatalf("ListActions = %d, %v", len(list), err)
	}
	list[0].ProposedActions[0].Action = "tampered-again"
	if again, _ := store.GetAction(ctx, rec.ActionID); again.ProposedActions[0].Action == "tampered-again" {
		t.Error("ListActions returned shared slices")
	}

	// ListAudit detail maps are copied as well.
	events, err := store.ListAudit(ctx, audit.Filter{})
	if err != nil || len(events) != 1 {
		t.Fatalf("ListAudit = %d, %v", len(events), err)
	}
	events[0].Detail["k"] = "tampered"
	again, _ := store.ListAudit(ctx, audit.Filter{})
	if again[0].Detail["k"] == "tampered" {
		t.Error("audit Detail map was shared with the caller")
	}
}

func TestMemoryStoreListOrderingLimitsAndCounts(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()
	base := time.Date(2026, 12, 18, 16, 0, 0, 0, time.UTC)

	// t0 (rejected), t1 (executed), t2 (executed, older tie-break by id)
	recs := []ActionRecord{
		storeRecord(t, "action_reject_candidate.json", StateRejected, base),
		storeRecord(t, "action_pod_pending.json", StateExecuted, base.Add(time.Second)),
		storeRecord(t, "action_no_approval.json", StateExecuted, base.Add(time.Second)),
	}
	for _, rec := range recs {
		if _, err := insertRecord(t, store, rec); err != nil {
			t.Fatalf("insert %s: %v", rec.ActionID, err)
		}
	}

	all, err := store.ListActions(ctx, ListFilter{})
	if err != nil {
		t.Fatalf("ListActions: %v", err)
	}
	if len(all) != 3 {
		t.Fatalf("ListActions = %d, want 3", len(all))
	}
	// created_at DESC, then action_id ASC: the two t1 rows are ordered by ID.
	want := []string{
		"72abe9d1-d211-57b6-bafa-a0580dd30cbe",
		"937a9058-e076-588e-8e65-27d72ef3dc7e",
		"7bcf8e22-d453-5384-b27c-28846ed7b634",
	}
	for i, id := range want {
		if all[i].ActionID != id {
			t.Errorf("all[%d] = %q, want %q", i, all[i].ActionID, id)
		}
	}

	executed, err := store.ListActions(ctx, ListFilter{State: string(StateExecuted)})
	if err != nil || len(executed) != 2 {
		t.Fatalf("executed list = %d, %v", len(executed), err)
	}
	limited, err := store.ListActions(ctx, ListFilter{Limit: 2})
	if err != nil || len(limited) != 2 {
		t.Fatalf("limited list = %d, %v", len(limited), err)
	}
	if limited[0].ActionID != want[0] || limited[1].ActionID != want[1] {
		t.Errorf("limited = %v", ids(limited))
	}

	counts, err := store.CountByState(ctx)
	if err != nil {
		t.Fatalf("CountByState: %v", err)
	}
	if counts[StateExecuted] != 2 || counts[StateRejected] != 1 || counts[StatePendingApproval] != 0 {
		t.Errorf("CountByState = %v", counts)
	}
}

func TestMemoryStoreAuditOrderingAndFilters(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()
	now := time.Date(2026, 12, 18, 16, 0, 0, 0, time.UTC)
	rec := storeRecord(t, "action_pod_pending.json", StateExecuted, now)
	if _, err := insertRecord(t, store, rec); err != nil {
		t.Fatalf("insert: %v", err)
	}

	events := []audit.Event{
		{ActionID: rec.ActionID, IncidentID: rec.IncidentID, Event: audit.EventProposed, Actor: audit.ActorSystem, ToState: string(StateProposed), CreatedAt: now},
		{ActionID: rec.ActionID, IncidentID: rec.IncidentID, Event: audit.EventExecuted, Actor: audit.ActorExecutor, FromState: string(StateApproved), ToState: string(StateExecuted), CreatedAt: now.Add(time.Second)},
		{ActionID: "other-action", Event: audit.EventProposed, Actor: audit.ActorSystem, ToState: string(StateProposed), CreatedAt: now.Add(2 * time.Second)},
	}
	if err := store.WithTx(ctx, func(tx Tx) error { return tx.AppendAudit(ctx, events...) }); err != nil {
		t.Fatalf("AppendAudit: %v", err)
	}

	all, err := store.ListAudit(ctx, audit.Filter{})
	if err != nil {
		t.Fatalf("ListAudit: %v", err)
	}
	if len(all) != 3 {
		t.Fatalf("all audit = %d, want 3", len(all))
	}
	// Newest first (ID DESC): other-action proposed (id 3), executed (id 2), proposed (id 1).
	if all[0].ID != 3 || all[0].ActionID != "other-action" {
		t.Errorf("all[0] = %+v", all[0])
	}
	if all[1].Event != audit.EventExecuted || all[2].Event != audit.EventProposed {
		t.Errorf("audit order = %v", auditNames(all))
	}

	byAction, err := store.ListAudit(ctx, audit.Filter{ActionID: rec.ActionID})
	if err != nil || len(byAction) != 2 {
		t.Fatalf("by action = %d, %v", len(byAction), err)
	}
	if byAction[0].Event != audit.EventExecuted || byAction[1].Event != audit.EventProposed {
		t.Errorf("by-action order = %v", auditNames(byAction))
	}

	byEvent, err := store.ListAudit(ctx, audit.Filter{Event: audit.EventProposed})
	if err != nil || len(byEvent) != 2 {
		t.Fatalf("by event = %d, %v", len(byEvent), err)
	}
	limited, err := store.ListAudit(ctx, audit.Filter{Limit: 1})
	if err != nil || len(limited) != 1 || limited[0].ID != 3 {
		t.Errorf("limited audit = %+v, %v", limited, err)
	}
}

func TestMemoryStoreWithTxRejectsCancelledContext(t *testing.T) {
	store := NewMemoryStore()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	err := store.WithTx(ctx, func(tx Tx) error {
		called = true
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("WithTx error = %v, want context.Canceled", err)
	}
	if called {
		t.Error("transaction body ran despite a cancelled context")
	}
}

// insertRecord runs a one-statement transaction that inserts rec.
func insertRecord(t *testing.T, store Store, rec ActionRecord) (bool, error) {
	t.Helper()
	var created bool
	err := store.WithTx(context.Background(), func(tx Tx) error {
		var err error
		created, err = tx.InsertAction(context.Background(), rec)
		return err
	})
	return created, err
}
