package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/audit"
)

// Postgres integration tests run against a real Postgres 16 when
// EXECUTOR_TEST_POSTGRES_DSN is set, for example:
//
//	EXECUTOR_TEST_POSTGRES_DSN=postgres://edap:edap@localhost:5433/edap_executor_test?sslmode=disable \
//	  go test ./internal/executor -run TestPostgres -v
//
// They truncate the executor tables, so they refuse to run against a database
// whose name does not contain "test". Without the env variable they skip.
func postgresTestStore(t *testing.T) *PostgresStore {
	t.Helper()
	dsn := strings.TrimSpace(os.Getenv("EXECUTOR_TEST_POSTGRES_DSN"))
	if dsn == "" {
		t.Skip("EXECUTOR_TEST_POSTGRES_DSN is not set; skipping Postgres integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	migrationsDir := filepath.Join("..", "..", "deploy", "postgres", "migrations")
	store, err := NewPostgresStore(ctx, dsn, migrationsDir)
	if err != nil {
		t.Fatalf("NewPostgresStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	var dbName string
	if err := store.pool.QueryRow(ctx, `SELECT current_database()`).Scan(&dbName); err != nil {
		t.Fatalf("current_database: %v", err)
	}
	if !strings.Contains(strings.ToLower(dbName), "test") {
		t.Fatalf("refusing to run destructive Postgres tests against database %q; set EXECUTOR_TEST_POSTGRES_DSN to a database whose name contains \"test\"", dbName)
	}
	if _, err := store.pool.Exec(ctx, `TRUNCATE executor_audit, executor_actions RESTART IDENTITY`); err != nil {
		t.Fatalf("truncate executor tables: %v", err)
	}
	return store
}

func newPostgresTestService(t *testing.T, autoApprove bool, exec Executor) (*PostgresStore, *Service, *Metrics) {
	t.Helper()
	store := postgresTestStore(t)
	if exec == nil {
		exec = newCountingExecutor()
	}
	m := NewMetrics()
	svc := NewService(store, exec, m, ServiceConfig{AutoApprove: autoApprove, Now: newFakeClock().Now}, discardLogger())
	return store, svc, m
}

// jsonEqual compares two JSON documents semantically. Postgres JSONB normalises
// whitespace and key order, so stored payloads are compared as decoded values
// rather than bytes.
func jsonEqual(t *testing.T, a, b []byte) bool {
	t.Helper()
	var av, bv any
	if err := json.Unmarshal(a, &av); err != nil {
		t.Fatalf("decode JSON %q: %v", a, err)
	}
	if err := json.Unmarshal(b, &bv); err != nil {
		t.Fatalf("decode JSON %q: %v", b, err)
	}
	return reflect.DeepEqual(av, bv)
}

func TestPostgresMigrationsAreIdempotent(t *testing.T) {
	store := postgresTestStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	migrationsDir := filepath.Join("..", "..", "deploy", "postgres", "migrations")

	// NewPostgresStore already applied them once; applying twice more must be a
	// no-op (idempotent CREATE ... IF NOT EXISTS).
	for i := 0; i < 2; i++ {
		if err := store.Migrate(ctx, migrationsDir); err != nil {
			t.Fatalf("Migrate run %d: %v", i+2, err)
		}
	}

	for _, table := range []string{"executor_actions", "executor_audit"} {
		var regclass *string
		if err := store.pool.QueryRow(ctx, `SELECT to_regclass($1)::text`, "public."+table).Scan(&regclass); err != nil {
			t.Fatalf("to_regclass(%s): %v", table, err)
		}
		if regclass == nil {
			t.Errorf("table %s does not exist after migrations", table)
		}
	}

	// The action_id PRIMARY KEY is the per-action uniqueness guarantee.
	var pkCount, fkCount, checkCount int
	if err := store.pool.QueryRow(ctx, `
		SELECT count(*) FROM pg_constraint c
		JOIN pg_class t ON t.oid = c.conrelid
		WHERE t.relname = 'executor_actions' AND c.contype = 'p'`).Scan(&pkCount); err != nil {
		t.Fatalf("query primary key: %v", err)
	}
	if pkCount != 1 {
		t.Errorf("executor_actions primary key count = %d, want 1", pkCount)
	}
	if err := store.pool.QueryRow(ctx, `
		SELECT count(*) FROM pg_constraint c
		JOIN pg_class t ON t.oid = c.conrelid
		WHERE t.relname = 'executor_audit' AND c.contype = 'f'`).Scan(&fkCount); err != nil {
		t.Fatalf("query foreign key: %v", err)
	}
	if fkCount != 1 {
		t.Errorf("executor_audit foreign key count = %d, want 1", fkCount)
	}
	if err := store.pool.QueryRow(ctx, `
		SELECT count(*) FROM pg_constraint c
		JOIN pg_class t ON t.oid = c.conrelid
		WHERE t.relname = 'executor_actions' AND c.contype = 'c'`).Scan(&checkCount); err != nil {
		t.Fatalf("query check constraint: %v", err)
	}
	if checkCount != 1 {
		t.Errorf("executor_actions check constraint count = %d, want 1", checkCount)
	}
}

func TestPostgresMigrateRejectsMissingDirectory(t *testing.T) {
	store := postgresTestStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := store.Migrate(ctx, filepath.Join(t.TempDir(), "nope")); err == nil {
		t.Error("Migrate on a missing directory succeeded, want error")
	}
	empty := t.TempDir()
	if err := store.Migrate(ctx, empty); err == nil || !strings.Contains(err.Error(), "no *.sql migrations") {
		t.Errorf("Migrate on an empty directory = %v, want a no-migrations error", err)
	}
}

func TestPostgresFullLifecycle(t *testing.T) {
	ce := newCountingExecutor()
	store, svc, m := newPostgresTestService(t, false, ce)
	ctx := context.Background()
	raw := readFixture(t, "action_pod_pending.json")
	msg := fixtureMessage(t, "action_pod_pending.json")
	actionID := msg.ActionID

	// --- ingest: proposed -> pending_approval ---
	res, err := svc.Ingest(ctx, msg, raw, testMeta(2, 42))
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	if !res.Created || res.Action.State != string(StatePendingApproval) {
		t.Fatalf("ingest = created:%v state:%q", res.Created, res.Action.State)
	}
	stored, err := store.GetAction(ctx, actionID)
	if err != nil {
		t.Fatalf("GetAction: %v", err)
	}
	if stored.State != string(StatePendingApproval) || stored.RequiresApproval != true {
		t.Errorf("stored = state:%q requires_approval:%v", stored.State, stored.RequiresApproval)
	}
	if stored.Source != (SourceRef{Topic: "actions_test", Partition: 2, Offset: 42}) {
		t.Errorf("stored source = %+v", stored.Source)
	}
	if stored.ApprovedAt != nil || stored.RejectedAt != nil || stored.ExecutedAt != nil || stored.FailedAt != nil {
		t.Errorf("pending timestamps should be SQL NULL after round-trip: %v %v %v %v", stored.ApprovedAt, stored.RejectedAt, stored.ExecutedAt, stored.FailedAt)
	}
	if stored.Execution != nil {
		t.Errorf("stored execution = %+v, want NULL", stored.Execution)
	}
	if !jsonEqual(t, stored.Message, raw) {
		t.Errorf("stored message differs semantically from the consumed JSON:\n%s", stored.Message)
	}
	if len(stored.ProposedActions) != 2 || stored.ProposedActions[0].Action != "update nodeSelector" {
		t.Errorf("stored proposed_actions = %+v", stored.ProposedActions)
	}

	// --- duplicate redelivery while pending ---
	dup, err := svc.Ingest(ctx, msg, raw, testMeta(2, 43))
	if err != nil {
		t.Fatalf("duplicate Ingest: %v", err)
	}
	if !dup.Duplicate || dup.Action.State != string(StatePendingApproval) {
		t.Errorf("duplicate = duplicate:%v state:%q", dup.Duplicate, dup.Action.State)
	}
	if ce.calls.Load() != 0 {
		t.Errorf("executor calls = %d, want 0", ce.calls.Load())
	}

	// --- approve: pending_approval -> approved -> executed ---
	app, err := svc.Approve(ctx, actionID, "alice", "looks right")
	if err != nil {
		t.Fatalf("Approve: %v", err)
	}
	if app.Outcome != OutcomeExecuted || app.Idempotent {
		t.Errorf("approve = outcome:%q idempotent:%v", app.Outcome, app.Idempotent)
	}
	if ce.calls.Load() != 1 {
		t.Errorf("executor calls = %d, want 1", ce.calls.Load())
	}

	stored, err = store.GetAction(ctx, actionID)
	if err != nil {
		t.Fatalf("GetAction after approve: %v", err)
	}
	if stored.State != string(StateExecuted) {
		t.Errorf("stored state = %q, want executed", stored.State)
	}
	if stored.DecidedBy != "alice" || stored.DecisionNote != "looks right" || stored.ApprovalSource != ApprovalSourceAPI {
		t.Errorf("stored decision = %q/%q/%q", stored.DecidedBy, stored.DecisionNote, stored.ApprovalSource)
	}
	if stored.AutoApproved {
		t.Error("AutoApproved = true for an API approval")
	}
	if stored.ApprovedAt == nil || stored.ExecutedAt == nil {
		t.Fatalf("stored approved_at/executed_at = %v/%v, want set", stored.ApprovedAt, stored.ExecutedAt)
	}
	if stored.RejectedAt != nil || stored.FailedAt != nil {
		t.Errorf("stored rejected_at/failed_at = %v/%v, want NULL", stored.RejectedAt, stored.FailedAt)
	}
	if stored.Execution == nil || !stored.Execution.Simulated || len(stored.Execution.Actions) != 2 {
		t.Fatalf("stored execution = %+v, want simulated result with 2 steps", stored.Execution)
	}
	if !strings.Contains(stored.Execution.Actions[0].Result, "simulated") {
		t.Errorf("stored step result = %q", stored.Execution.Actions[0].Result)
	}

	// --- approving twice / redelivering after execution executes once ---
	again, err := svc.Approve(ctx, actionID, "bob", "")
	if err != nil {
		t.Fatalf("second Approve: %v", err)
	}
	if again.Outcome != OutcomeAlreadyExecuted || !again.Idempotent {
		t.Errorf("second approve = outcome:%q idempotent:%v", again.Outcome, again.Idempotent)
	}
	dupAfter, err := svc.Ingest(ctx, msg, raw, testMeta(2, 44))
	if err != nil {
		t.Fatalf("duplicate Ingest after execution: %v", err)
	}
	if !dupAfter.Duplicate || dupAfter.Action.State != string(StateExecuted) {
		t.Errorf("duplicate after execution = duplicate:%v state:%q", dupAfter.Duplicate, dupAfter.Action.State)
	}
	if ce.calls.Load() != 1 {
		t.Errorf("executor calls = %d, want 1", ce.calls.Load())
	}
	events := auditForAction(t, store, actionID)
	if got, want := auditNames(events), []string{
		audit.EventProposed, audit.EventPendingApproval, audit.EventDuplicateDelivery,
		audit.EventApproved, audit.EventExecuted, audit.EventDuplicateDelivery,
	}; !equalStrings(got, want) {
		t.Errorf("pod audit events = %v, want %v", got, want)
	}
	// The duplicate audit carries the Kafka source that delivered it.
	if off, ok := detailInt(events[2].Detail["offset"]); !ok || off != 43 || events[2].Detail["state"] != string(StatePendingApproval) {
		t.Errorf("duplicate audit detail = %+v", events[2].Detail)
	}

	// --- reject flow: pending -> rejected, then approve conflicts ---
	rejectRaw := readFixture(t, "action_reject_candidate.json")
	rejectMsg := fixtureMessage(t, "action_reject_candidate.json")
	if _, err := svc.Ingest(ctx, rejectMsg, rejectRaw, testMeta(1, 50)); err != nil {
		t.Fatalf("Ingest reject candidate: %v", err)
	}
	rej, err := svc.Reject(ctx, rejectMsg.ActionID, "bob", "no change window")
	if err != nil {
		t.Fatalf("Reject: %v", err)
	}
	if rej.Outcome != OutcomeRejected || rej.Action.State != string(StateRejected) {
		t.Errorf("reject = outcome:%q state:%q", rej.Outcome, rej.Action.State)
	}
	rejStored, err := store.GetAction(ctx, rejectMsg.ActionID)
	if err != nil {
		t.Fatalf("GetAction rejected: %v", err)
	}
	if rejStored.RejectReason != "no change window" || rejStored.RejectedAt == nil || rejStored.ExecutedAt != nil {
		t.Errorf("rejected stored = %+v", rejStored)
	}
	if _, err := svc.Approve(ctx, rejectMsg.ActionID, "alice", ""); !errors.Is(err, ErrConflict) {
		t.Errorf("Approve rejected error = %v, want ErrConflict", err)
	}
	if _, err := svc.Reject(ctx, rejectMsg.ActionID, "carol", "again"); err != nil {
		t.Errorf("second Reject: %v", err)
	}

	// --- requires_approval=false policy path: auto-executed ---
	noApprovalRaw := readFixture(t, "action_no_approval.json")
	noApprovalMsg := fixtureMessage(t, "action_no_approval.json")
	autoRes, err := svc.Ingest(ctx, noApprovalMsg, noApprovalRaw, testMeta(0, 60))
	if err != nil {
		t.Fatalf("Ingest no-approval: %v", err)
	}
	if autoRes.Action.State != string(StateExecuted) || autoRes.Action.ApprovalSource != ApprovalSourcePolicy {
		t.Errorf("policy action = state:%q source:%q", autoRes.Action.State, autoRes.Action.ApprovalSource)
	}
	wantMetric(t, "executions_total{executed}", testutilFloat(m.ExecutionsTotal.WithLabelValues("executed")), 2)

	// --- list, filter, count ---
	all, err := svc.ListActions(ctx, "", 0)
	if err != nil {
		t.Fatalf("ListActions: %v", err)
	}
	if len(all) != 3 {
		t.Fatalf("ListActions = %d rows, want 3", len(all))
	}
	// Newest first by created_at. The reject candidate was ingested after the
	// pod action's duplicate/approve events, so its created_at is newer than
	// the pod action's; no-approval was ingested last.
	if all[0].ActionID != noApprovalMsg.ActionID || all[1].ActionID != rejectMsg.ActionID || all[2].ActionID != msg.ActionID {
		t.Errorf("ListActions order = %v, want [no_approval reject_candidate pod_pending]", ids(all))
	}
	for i := 1; i < len(all); i++ {
		if all[i-1].CreatedAt.Before(all[i].CreatedAt) {
			t.Errorf("ListActions not newest-first at %d: %v before %v", i, all[i-1].CreatedAt, all[i].CreatedAt)
		}
	}
	if got, err := svc.ListActions(ctx, string(StateExecuted), 0); err != nil || len(got) != 2 {
		t.Errorf("ListActions executed = %d rows, %v", len(got), err)
	}
	if got, err := svc.ListActions(ctx, "", 1); err != nil || len(got) != 1 || got[0].ActionID != noApprovalMsg.ActionID {
		t.Errorf("ListActions limit 1 = %v, %v", ids(got), err)
	}
	counts, err := store.CountByState(ctx)
	if err != nil {
		t.Fatalf("CountByState: %v", err)
	}
	if counts[StateExecuted] != 2 || counts[StateRejected] != 1 || counts[StatePendingApproval] != 0 {
		t.Errorf("CountByState = %v", counts)
	}

	// --- audit listing newest-first with filters ---
	auditAll, err := svc.ListAudit(ctx, audit.Filter{})
	if err != nil {
		t.Fatalf("ListAudit: %v", err)
	}
	// pod: 6 events (proposed, pending, duplicate, approved, executed, duplicate);
	// reject: 3 (proposed, pending, rejected; the idempotent second reject adds
	// none); no-approval: 3 (proposed, approved, executed).
	if len(auditAll) != 12 {
		t.Errorf("audit events = %d, want 12", len(auditAll))
	}
	for i := 1; i < len(auditAll); i++ {
		if auditAll[i-1].ID <= auditAll[i].ID {
			t.Errorf("audit not newest-first: id %d then %d", auditAll[i-1].ID, auditAll[i].ID)
		}
	}
	podAudit, err := svc.ListAudit(ctx, audit.Filter{ActionID: actionID})
	if err != nil {
		t.Fatalf("ListAudit by action: %v", err)
	}
	if got, want := auditNames(podAudit), []string{
		audit.EventDuplicateDelivery, audit.EventExecuted, audit.EventApproved,
		audit.EventDuplicateDelivery, audit.EventPendingApproval, audit.EventProposed,
	}; !equalStrings(got, want) {
		t.Errorf("pod audit (newest first) = %v, want %v", got, want)
	}
	executedAudit, err := svc.ListAudit(ctx, audit.Filter{Event: audit.EventExecuted})
	if err != nil || len(executedAudit) != 2 {
		t.Errorf("executed audit = %d rows, %v", len(executedAudit), err)
	}
	limitedAudit, err := svc.ListAudit(ctx, audit.Filter{Limit: 3})
	if err != nil || len(limitedAudit) != 3 || limitedAudit[0].ID != auditAll[0].ID {
		t.Errorf("limited audit = %d rows, %v", len(limitedAudit), err)
	}
}

func TestPostgresAutoApproveMode(t *testing.T) {
	ce := newCountingExecutor()
	store, svc, m := newPostgresTestService(t, true, ce)
	ctx := context.Background()
	raw := readFixture(t, "action_pod_pending.json")
	msg := fixtureMessage(t, "action_pod_pending.json")

	res, err := svc.Ingest(ctx, msg, raw, testMeta(0, 1))
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	if res.Action.State != string(StateExecuted) || !res.Action.AutoApproved || res.Action.ApprovalSource != ApprovalSourceAuto {
		t.Fatalf("auto ingest = state:%q auto:%v source:%q", res.Action.State, res.Action.AutoApproved, res.Action.ApprovalSource)
	}
	stored, err := store.GetAction(ctx, msg.ActionID)
	if err != nil {
		t.Fatalf("GetAction: %v", err)
	}
	if stored.DecidedBy != audit.ActorAutoApprove || stored.DecisionNote != "EXECUTOR_AUTO_APPROVE=true" {
		t.Errorf("stored decider/note = %q/%q", stored.DecidedBy, stored.DecisionNote)
	}
	if stored.Execution == nil || !stored.Execution.Simulated {
		t.Errorf("stored execution = %+v", stored.Execution)
	}
	events := auditForAction(t, store, msg.ActionID)
	if got, want := auditNames(events), []string{audit.EventProposed, audit.EventApproved, audit.EventExecuted}; !equalStrings(got, want) {
		t.Errorf("audit events = %v, want %v", got, want)
	}
	if events[1].Actor != audit.ActorAutoApprove || events[1].Detail["source"] != ApprovalSourceAuto {
		t.Errorf("auto-approved audit = %+v", events[1])
	}

	// Redelivery is a duplicate and never executes again.
	dup, err := svc.Ingest(ctx, msg, raw, testMeta(0, 2))
	if err != nil || !dup.Duplicate || ce.calls.Load() != 1 {
		t.Errorf("duplicate = dup:%v calls:%d err:%v", dup.Duplicate, ce.calls.Load(), err)
	}
	wantMetric(t, "approvals_total{approved,auto}", testutilFloat(m.ApprovalsTotal.WithLabelValues("approved", ApprovalSourceAuto)), 1)
	wantMetric(t, "executions_total{executed}", testutilFloat(m.ExecutionsTotal.WithLabelValues("executed")), 1)
	wantMetric(t, "duplicates_total", testutilFloat(m.DuplicatesTotal), 1)
}

func TestPostgresExecutionFailurePersistsFailed(t *testing.T) {
	ce := newCountingExecutor()
	ce.fail = errors.New("simulated executor exploded")
	store, svc, m := newPostgresTestService(t, true, ce)
	ctx := context.Background()
	raw := readFixture(t, "action_pod_pending.json")
	msg := fixtureMessage(t, "action_pod_pending.json")

	res, err := svc.Ingest(ctx, msg, raw, testMeta(0, 1))
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	if res.Action.State != string(StateFailed) {
		t.Fatalf("state = %q, want failed", res.Action.State)
	}
	stored, err := store.GetAction(ctx, msg.ActionID)
	if err != nil {
		t.Fatalf("GetAction: %v", err)
	}
	if stored.State != string(StateFailed) {
		t.Errorf("stored state = %q", stored.State)
	}
	if stored.FailureReason != "simulated executor exploded" {
		t.Errorf("stored failure_reason = %q", stored.FailureReason)
	}
	if stored.Execution != nil {
		t.Errorf("stored execution = %+v, want SQL NULL", stored.Execution)
	}
	if stored.FailedAt == nil || stored.ExecutedAt != nil {
		t.Errorf("stored failed_at/executed_at = %v/%v", stored.FailedAt, stored.ExecutedAt)
	}
	if stored.ApprovedAt == nil {
		t.Errorf("approved_at = nil, want the approval recorded before the failure")
	}
	events := auditForAction(t, store, msg.ActionID)
	if got, want := auditNames(events), []string{audit.EventProposed, audit.EventApproved, audit.EventFailed}; !equalStrings(got, want) {
		t.Errorf("audit events = %v, want %v", got, want)
	}
	if events[2].Detail["error"] != "simulated executor exploded" {
		t.Errorf("failed audit detail = %+v", events[2].Detail)
	}

	// failed is terminal: a second approve does not retry execution.
	again, err := svc.Approve(ctx, msg.ActionID, "alice", "")
	if err != nil || again.Outcome != OutcomeAlreadyFailed || !again.Idempotent {
		t.Errorf("second approve = outcome:%q idempotent:%v err:%v", again.Outcome, again.Idempotent, err)
	}
	if ce.calls.Load() != 1 {
		t.Errorf("executor calls = %d, want 1", ce.calls.Load())
	}
	wantMetric(t, "executions_total{failed}", testutilFloat(m.ExecutionsTotal.WithLabelValues("failed")), 1)
	wantMetric(t, "executions_total{executed}", testutilFloat(m.ExecutionsTotal.WithLabelValues("executed")), 0)
}

func TestPostgresConcurrentApproveExecutesOnce(t *testing.T) {
	ce := newCountingExecutor()
	store, svc, m := newPostgresTestService(t, false, ce)
	ctx := context.Background()
	raw := readFixture(t, "action_pod_pending.json")
	msg := fixtureMessage(t, "action_pod_pending.json")
	if _, err := svc.Ingest(ctx, msg, raw, testMeta(0, 1)); err != nil {
		t.Fatalf("Ingest: %v", err)
	}

	// Eight concurrent approvals exercise the SELECT ... FOR UPDATE row lock in
	// the Postgres transaction.
	const callers = 8
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		outcomes = map[string]int{}
		errs     []error
	)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res, err := svc.Approve(ctx, msg.ActionID, fmt.Sprintf("approver-%d", i), "")
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err)
				return
			}
			outcomes[res.Outcome]++
		}(i)
	}
	wg.Wait()

	if len(errs) > 0 {
		t.Fatalf("concurrent Approve errors: %v", errs)
	}
	if outcomes[OutcomeExecuted] != 1 {
		t.Errorf("executed outcomes = %d, want 1 (got %v)", outcomes[OutcomeExecuted], outcomes)
	}
	if outcomes[OutcomeAlreadyExecuted] != callers-1 {
		t.Errorf("already_executed outcomes = %d, want %d (got %v)", outcomes[OutcomeAlreadyExecuted], callers-1, outcomes)
	}
	if got := ce.calls.Load(); got != 1 {
		t.Errorf("executor calls = %d, want 1", got)
	}

	stored, err := store.GetAction(ctx, msg.ActionID)
	if err != nil {
		t.Fatalf("GetAction: %v", err)
	}
	if stored.State != string(StateExecuted) {
		t.Errorf("state = %q, want executed", stored.State)
	}
	events := auditForAction(t, store, msg.ActionID)
	executedEvents, approvedEvents := 0, 0
	for _, ev := range events {
		switch ev.Event {
		case audit.EventExecuted:
			executedEvents++
		case audit.EventApproved:
			approvedEvents++
		}
	}
	if executedEvents != 1 {
		t.Errorf("executed audit events = %d, want 1", executedEvents)
	}
	if approvedEvents != 1 {
		t.Errorf("approved audit events = %d, want 1", approvedEvents)
	}
	wantMetric(t, "executions_total{executed}", testutilFloat(m.ExecutionsTotal.WithLabelValues("executed")), 1)
	wantMetric(t, "approvals_total{approved,api}", testutilFloat(m.ApprovalsTotal.WithLabelValues("approved", ApprovalSourceAPI)), 1)
}

func TestPostgresTransactionRollback(t *testing.T) {
	store := postgresTestStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	rec := storeRecord(t, "action_pod_pending.json", StateProposed, time.Now().UTC())
	boom := errors.New("boom")

	err := store.WithTx(ctx, func(tx Tx) error {
		if _, err := tx.InsertAction(ctx, rec); err != nil {
			return err
		}
		if err := tx.AppendAudit(ctx, audit.Event{
			ActionID: rec.ActionID, IncidentID: rec.IncidentID, Event: audit.EventProposed,
			Actor: audit.ActorSystem, ToState: string(StateProposed), CreatedAt: time.Now().UTC(),
		}); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("WithTx error = %v, want boom", err)
	}
	if _, err := store.GetAction(ctx, rec.ActionID); !errors.Is(err, ErrNotFound) {
		t.Errorf("row survived rollback: %v", err)
	}
	events, err := store.ListAudit(ctx, audit.Filter{})
	if err != nil {
		t.Fatalf("ListAudit: %v", err)
	}
	if len(events) != 0 {
		t.Errorf("audit survived rollback: %+v", events)
	}
}

func TestPostgresAuditForeignKeyKeepsTrailConsistent(t *testing.T) {
	store := postgresTestStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	rec := storeRecord(t, "action_pod_pending.json", StateProposed, time.Now().UTC())

	// An audit event for an action that does not exist must fail, rolling back
	// the valid insert made earlier in the same transaction.
	err := store.WithTx(ctx, func(tx Tx) error {
		if _, err := tx.InsertAction(ctx, rec); err != nil {
			return err
		}
		return tx.AppendAudit(ctx, audit.Event{
			ActionID: "no-such-action", IncidentID: "x", Event: audit.EventProposed,
			Actor: audit.ActorSystem, ToState: string(StateProposed), CreatedAt: time.Now().UTC(),
		})
	})
	if err == nil {
		t.Fatal("AppendAudit for a missing action succeeded, want FK violation")
	}
	if _, err := store.GetAction(ctx, rec.ActionID); !errors.Is(err, ErrNotFound) {
		t.Errorf("insert survived a failed audit FK: %v", err)
	}
}

func TestPostgresDuplicateInsertIsUnique(t *testing.T) {
	store := postgresTestStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	rec := storeRecord(t, "action_pod_pending.json", StatePendingApproval, time.Now().UTC())

	created, err := insertRecord(t, store, rec)
	if err != nil || !created {
		t.Fatalf("first insert = %v, %v", created, err)
	}
	created, err = insertRecord(t, store, rec)
	if err != nil || created {
		t.Fatalf("duplicate insert = %v, %v; want false, nil", created, err)
	}
	var count int
	if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM executor_actions WHERE action_id = $1`, rec.ActionID).Scan(&count); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	if count != 1 {
		t.Errorf("rows for %s = %d, want 1", rec.ActionID, count)
	}
}

func TestPostgresListOrderingAndLimits(t *testing.T) {
	store := postgresTestStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	base := time.Date(2026, 12, 18, 16, 0, 0, 0, time.UTC)

	// t0 (rejected), t1 (executed), t1 (executed); the two t1 rows are ordered
	// by action_id ascending as the deterministic tie-breaker.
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
	want := []string{
		"72abe9d1-d211-57b6-bafa-a0580dd30cbe",
		"937a9058-e076-588e-8e65-27d72ef3dc7e",
		"7bcf8e22-d453-5384-b27c-28846ed7b634",
	}
	if len(all) != 3 {
		t.Fatalf("ListActions = %d rows, want 3", len(all))
	}
	for i, id := range want {
		if all[i].ActionID != id {
			t.Errorf("all[%d] = %q, want %q", i, all[i].ActionID, id)
		}
	}

	executed, err := store.ListActions(ctx, ListFilter{State: string(StateExecuted)})
	if err != nil || len(executed) != 2 {
		t.Errorf("executed = %d rows, %v", len(executed), err)
	}
	limited, err := store.ListActions(ctx, ListFilter{Limit: 2})
	if err != nil || len(limited) != 2 || limited[0].ActionID != want[0] || limited[1].ActionID != want[1] {
		t.Errorf("limited = %v, %v", ids(limited), err)
	}

	counts, err := store.CountByState(ctx)
	if err != nil {
		t.Fatalf("CountByState: %v", err)
	}
	if counts[StateExecuted] != 2 || counts[StateRejected] != 1 {
		t.Errorf("CountByState = %v", counts)
	}
}

// TestPostgresLiveActionRoundTrip feeds the exact message the live Python
// consumer produced (DeepSeek + RAG, 2026-12-18) through the real Postgres
// store and state machine: ingest -> pending -> approve -> simulated execution
// -> audit, then redelivery and double-approve idempotency.
func TestPostgresLiveActionRoundTrip(t *testing.T) {
	ce := newCountingExecutor()
	store, svc, m := newPostgresTestService(t, false, ce)
	ctx := context.Background()
	raw := readFixture(t, "action_live_pvc_pending.json")
	msg, err := ParseActionMessage(raw)
	if err != nil {
		t.Fatalf("ParseActionMessage(live): %v", err)
	}

	res, err := svc.Ingest(ctx, msg, raw, testMeta(0, 1))
	if err != nil {
		t.Fatalf("Ingest live action: %v", err)
	}
	if res.Action.State != string(StatePendingApproval) {
		t.Fatalf("live action state = %q, want pending_approval", res.Action.State)
	}
	if !res.Action.RequiresApproval || res.Action.IncidentType != "pvc_pending" {
		t.Errorf("live action flags = requires:%v type:%q", res.Action.RequiresApproval, res.Action.IncidentType)
	}

	stored, err := store.GetAction(ctx, msg.ActionID)
	if err != nil {
		t.Fatalf("GetAction: %v", err)
	}
	if !jsonEqual(t, stored.Message, raw) {
		t.Error("stored live message differs semantically from the consumed message")
	}
	if len(stored.ProposedActions) != 2 {
		t.Errorf("stored proposed actions = %d, want 2", len(stored.ProposedActions))
	}
	if !strings.Contains(string(stored.Message), "search_runbook") {
		t.Error("stored live message lost the agent tools metadata")
	}
	if !strings.Contains(string(stored.Message), "severity") || !strings.Contains(string(stored.Message), "suggestion") {
		t.Error("stored live message lost the extra diagnosis fields (severity/suggestion)")
	}

	app, err := svc.Approve(ctx, msg.ActionID, "operator", "approved for simulated run")
	if err != nil {
		t.Fatalf("Approve live action: %v", err)
	}
	if app.Outcome != OutcomeExecuted || ce.calls.Load() != 1 {
		t.Errorf("approve live action = outcome:%q calls:%d", app.Outcome, ce.calls.Load())
	}
	stored, err = store.GetAction(ctx, msg.ActionID)
	if err != nil {
		t.Fatalf("GetAction after approve: %v", err)
	}
	if stored.Execution == nil || len(stored.Execution.Actions) != 2 {
		t.Fatalf("execution = %+v, want 2 simulated steps", stored.Execution)
	}
	if !strings.Contains(stored.Execution.Actions[0].Action, "StorageClass") {
		t.Errorf("first simulated step action = %q, want the live proposed action", stored.Execution.Actions[0].Action)
	}

	// Redelivery + second approve: one simulated execution only.
	if dup, err := svc.Ingest(ctx, msg, raw, testMeta(0, 2)); err != nil || !dup.Duplicate {
		t.Errorf("live redelivery = dup:%v err:%v", dup.Duplicate, err)
	}
	if again, err := svc.Approve(ctx, msg.ActionID, "operator", ""); err != nil || again.Outcome != OutcomeAlreadyExecuted {
		t.Errorf("second live approve = outcome:%q err:%v", again.Outcome, err)
	}
	if ce.calls.Load() != 1 {
		t.Errorf("executor calls = %d, want 1", ce.calls.Load())
	}
	events := auditForAction(t, store, msg.ActionID)
	if got, want := auditNames(events), []string{
		audit.EventProposed, audit.EventPendingApproval, audit.EventApproved,
		audit.EventExecuted, audit.EventDuplicateDelivery,
	}; !equalStrings(got, want) {
		t.Errorf("live audit events = %v, want %v", got, want)
	}
	wantMetric(t, "executions_total{executed}", testutilFloat(m.ExecutionsTotal.WithLabelValues("executed")), 1)
	wantMetric(t, "duplicates_total", testutilFloat(m.DuplicatesTotal), 1)
}
