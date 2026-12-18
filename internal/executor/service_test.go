package executor

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/audit"
)

func wantMetric(t *testing.T, name string, got, want float64) {
	t.Helper()
	if got != want {
		t.Errorf("%s = %v, want %v", name, got, want)
	}
}

func TestIngestRequiresApprovalRoutesToPending(t *testing.T) {
	env := newTestEnv(t, false)
	raw := readFixture(t, "action_pod_pending.json")
	msg := fixtureMessage(t, "action_pod_pending.json")

	res, err := env.svc.Ingest(context.Background(), msg, raw, testMeta(1, 10))
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	if !res.Created || res.Duplicate {
		t.Errorf("Created/Duplicate = %v/%v, want true/false", res.Created, res.Duplicate)
	}
	if got, want := transitionStrings(res.Transitions), []string{"->proposed", "proposed->pending_approval"}; !equalStrings(got, want) {
		t.Errorf("transitions = %v, want %v", got, want)
	}
	if res.Action.State != string(StatePendingApproval) {
		t.Errorf("state = %q, want pending_approval", res.Action.State)
	}
	if !res.Action.RequiresApproval {
		t.Error("RequiresApproval = false, want true")
	}
	if res.Action.AutoApproved || res.Action.ApprovalSource != "" {
		t.Errorf("AutoApproved/ApprovalSource = %v/%q, want false/\"\"", res.Action.AutoApproved, res.Action.ApprovalSource)
	}
	if env.exec.calls.Load() != 0 {
		t.Errorf("executor calls = %d, want 0 (pending action must not execute)", env.exec.calls.Load())
	}

	rec := env.getAction(msg.ActionID)
	if rec.State != string(StatePendingApproval) {
		t.Errorf("stored state = %q", rec.State)
	}
	if rec.Execution != nil {
		t.Errorf("Execution = %+v, want nil", rec.Execution)
	}
	if rec.ApprovedAt != nil || rec.RejectedAt != nil || rec.ExecutedAt != nil || rec.FailedAt != nil {
		t.Errorf("decision/execution timestamps should be nil: %v %v %v %v", rec.ApprovedAt, rec.RejectedAt, rec.ExecutedAt, rec.FailedAt)
	}
	if rec.CreatedAt.IsZero() || rec.UpdatedAt.IsZero() {
		t.Error("CreatedAt/UpdatedAt are zero")
	}
	if rec.Source != (SourceRef{Topic: "actions_test", Partition: 1, Offset: 10}) {
		t.Errorf("Source = %+v", rec.Source)
	}
	if len(rec.ProposedActions) != 2 || rec.ProposedActions[0].Action != "update nodeSelector" {
		t.Errorf("ProposedActions = %+v", rec.ProposedActions)
	}
	if string(rec.Message) != string(raw) {
		t.Errorf("stored message differs from the consumed bytes")
	}

	events := auditForAction(t, env.store, msg.ActionID)
	if got, want := auditNames(events), []string{audit.EventProposed, audit.EventPendingApproval}; !equalStrings(got, want) {
		t.Fatalf("audit events = %v, want %v", got, want)
	}
	if events[0].Actor != audit.ActorSystem || events[0].FromState != "" || events[0].ToState != string(StateProposed) {
		t.Errorf("proposed audit = %+v", events[0])
	}
	if events[0].Detail["topic"] != "actions_test" || events[0].Detail["offset"] != int64(10) {
		t.Errorf("proposed audit detail = %+v", events[0].Detail)
	}
	if events[1].Actor != audit.ActorSystem || events[1].FromState != string(StateProposed) || events[1].ToState != string(StatePendingApproval) {
		t.Errorf("pending audit = %+v", events[1])
	}
	if events[1].IncidentID != msg.IncidentID {
		t.Errorf("audit incident_id = %q", events[1].IncidentID)
	}

	wantMetric(t, "actions_total{proposed}", testutil.ToFloat64(env.metrics.ActionsTotal.WithLabelValues("proposed")), 1)
	wantMetric(t, "actions_total{pending_approval}", testutil.ToFloat64(env.metrics.ActionsTotal.WithLabelValues("pending_approval")), 1)
	wantMetric(t, "actions_total{approved}", testutil.ToFloat64(env.metrics.ActionsTotal.WithLabelValues("approved")), 0)
	wantMetric(t, "actions_total{executed}", testutil.ToFloat64(env.metrics.ActionsTotal.WithLabelValues("executed")), 0)
	wantMetric(t, "actions_current{proposed}", testutil.ToFloat64(env.metrics.ActionsCurrent.WithLabelValues("proposed")), 0)
	wantMetric(t, "actions_current{pending_approval}", testutil.ToFloat64(env.metrics.ActionsCurrent.WithLabelValues("pending_approval")), 1)
	wantMetric(t, "duplicates_total", testutil.ToFloat64(env.metrics.DuplicatesTotal), 0)
	wantMetric(t, "approvals_total{approved,api}", testutil.ToFloat64(env.metrics.ApprovalsTotal.WithLabelValues("approved", ApprovalSourceAPI)), 0)
	wantMetric(t, "executions_total{executed}", testutil.ToFloat64(env.metrics.ExecutionsTotal.WithLabelValues("executed")), 0)
}

func TestApproveExecutesSimulatedActionOnce(t *testing.T) {
	env := newTestEnv(t, false)
	msg := fixtureMessage(t, "action_pod_pending.json")
	env.ingestFixture("action_pod_pending.json", 1, 10)

	res, err := env.svc.Approve(context.Background(), msg.ActionID, "alice", "looks right")
	if err != nil {
		t.Fatalf("Approve: %v", err)
	}
	if res.Outcome != OutcomeExecuted || res.Idempotent {
		t.Errorf("outcome/idempotent = %q/%v, want executed/false", res.Outcome, res.Idempotent)
	}
	if got, want := transitionStrings(res.Transitions), []string{"pending_approval->approved", "approved->executed"}; !equalStrings(got, want) {
		t.Errorf("transitions = %v, want %v", got, want)
	}
	if env.exec.calls.Load() != 1 {
		t.Fatalf("executor calls = %d, want 1", env.exec.calls.Load())
	}

	rec := res.Action
	if rec.State != string(StateExecuted) {
		t.Errorf("state = %q, want executed", rec.State)
	}
	if rec.DecidedBy != "alice" || rec.DecisionNote != "looks right" {
		t.Errorf("DecidedBy/DecisionNote = %q/%q", rec.DecidedBy, rec.DecisionNote)
	}
	if rec.ApprovalSource != ApprovalSourceAPI || rec.AutoApproved {
		t.Errorf("ApprovalSource/AutoApproved = %q/%v, want api/false", rec.ApprovalSource, rec.AutoApproved)
	}
	if rec.ApprovedAt == nil || rec.ExecutedAt == nil {
		t.Fatalf("ApprovedAt/ExecutedAt = %v/%v, want both set", rec.ApprovedAt, rec.ExecutedAt)
	}
	if rec.RejectedAt != nil || rec.FailedAt != nil {
		t.Errorf("RejectedAt/FailedAt should be nil: %v/%v", rec.RejectedAt, rec.FailedAt)
	}
	if rec.Execution == nil {
		t.Fatal("Execution = nil, want simulated result")
	}
	if !rec.Execution.Simulated {
		t.Error("Execution.Simulated = false")
	}
	if len(rec.Execution.Actions) != 2 {
		t.Fatalf("Execution.Actions = %d, want 2", len(rec.Execution.Actions))
	}
	if rec.Execution.Actions[0].Action != "update nodeSelector" {
		t.Errorf("Execution.Actions[0].Action = %q", rec.Execution.Actions[0].Action)
	}
	for i, step := range rec.Execution.Actions {
		if step.Index != i {
			t.Errorf("step[%d].Index = %d", i, step.Index)
		}
		if !contains(step.Result, "simulated") || !contains(step.Result, "no change was made") {
			t.Errorf("step[%d].Result = %q, want a simulated no-op description", i, step.Result)
		}
	}
	if !contains(rec.Execution.Summary, "simulated 2 proposed action(s)") {
		t.Errorf("Execution.Summary = %q", rec.Execution.Summary)
	}

	events := auditForAction(t, env.store, msg.ActionID)
	if got, want := auditNames(events), []string{audit.EventProposed, audit.EventPendingApproval, audit.EventApproved, audit.EventExecuted}; !equalStrings(got, want) {
		t.Fatalf("audit events = %v, want %v", got, want)
	}
	approved := events[2]
	if approved.Actor != "alice" || approved.FromState != string(StatePendingApproval) || approved.ToState != string(StateApproved) {
		t.Errorf("approved audit = %+v", approved)
	}
	if approved.Detail["source"] != ApprovalSourceAPI || approved.Detail["note"] != "looks right" {
		t.Errorf("approved audit detail = %+v", approved.Detail)
	}
	executed := events[3]
	if executed.Actor != audit.ActorExecutor || executed.FromState != string(StateApproved) || executed.ToState != string(StateExecuted) {
		t.Errorf("executed audit = %+v", executed)
	}
	if executed.Detail["simulated"] != true || executed.Detail["action_count"] != 2 {
		t.Errorf("executed audit detail = %+v", executed.Detail)
	}

	wantMetric(t, "actions_total{approved}", testutil.ToFloat64(env.metrics.ActionsTotal.WithLabelValues("approved")), 1)
	wantMetric(t, "actions_total{executed}", testutil.ToFloat64(env.metrics.ActionsTotal.WithLabelValues("executed")), 1)
	wantMetric(t, "actions_current{executed}", testutil.ToFloat64(env.metrics.ActionsCurrent.WithLabelValues("executed")), 1)
	wantMetric(t, "actions_current{pending_approval}", testutil.ToFloat64(env.metrics.ActionsCurrent.WithLabelValues("pending_approval")), 0)
	wantMetric(t, "approvals_total{approved,api}", testutil.ToFloat64(env.metrics.ApprovalsTotal.WithLabelValues("approved", ApprovalSourceAPI)), 1)
	wantMetric(t, "executions_total{executed}", testutil.ToFloat64(env.metrics.ExecutionsTotal.WithLabelValues("executed")), 1)

	// Approving (or "executing") a second time must be a pure no-op.
	executedAt := *rec.ExecutedAt
	again, err := env.svc.Approve(context.Background(), msg.ActionID, "bob", "second click")
	if err != nil {
		t.Fatalf("second Approve: %v", err)
	}
	if again.Outcome != OutcomeAlreadyExecuted || !again.Idempotent {
		t.Errorf("second outcome/idempotent = %q/%v, want already_executed/true", again.Outcome, again.Idempotent)
	}
	if env.exec.calls.Load() != 1 {
		t.Errorf("executor calls after second approve = %d, want 1", env.exec.calls.Load())
	}
	if again.Action.DecidedBy != "alice" {
		t.Errorf("DecidedBy changed to %q; the original approval must stand", again.Action.DecidedBy)
	}
	if again.Action.ExecutedAt == nil || !again.Action.ExecutedAt.Equal(executedAt) {
		t.Errorf("ExecutedAt moved from %v to %v; the simulation must not run again", executedAt, again.Action.ExecutedAt)
	}
	if got := len(auditForAction(t, env.store, msg.ActionID)); got != 4 {
		t.Errorf("audit rows after second approve = %d, want 4 (no new transition)", got)
	}
	wantMetric(t, "executions_total{executed} after second approve", testutil.ToFloat64(env.metrics.ExecutionsTotal.WithLabelValues("executed")), 1)
	wantMetric(t, "approvals_total{approved,api} after second approve", testutil.ToFloat64(env.metrics.ApprovalsTotal.WithLabelValues("approved", ApprovalSourceAPI)), 1)
}

func TestApproveConcurrentExecutesOnce(t *testing.T) {
	env := newTestEnv(t, false)
	msg := fixtureMessage(t, "action_pod_pending.json")
	env.ingestFixture("action_pod_pending.json", 0, 1)

	const callers = 10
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
			res, err := env.svc.Approve(context.Background(), msg.ActionID, fmt.Sprintf("approver-%d", i), "")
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
		t.Errorf("executed outcomes = %d, want exactly 1 (got %v)", outcomes[OutcomeExecuted], outcomes)
	}
	if outcomes[OutcomeAlreadyExecuted] != callers-1 {
		t.Errorf("already_executed outcomes = %d, want %d (got %v)", outcomes[OutcomeAlreadyExecuted], callers-1, outcomes)
	}
	if got := env.exec.calls.Load(); got != 1 {
		t.Errorf("executor calls = %d, want 1", got)
	}
	events := auditForAction(t, env.store, msg.ActionID)
	executedEvents := 0
	for _, ev := range events {
		if ev.Event == audit.EventExecuted {
			executedEvents++
		}
	}
	if executedEvents != 1 {
		t.Errorf("executed audit events = %d, want 1", executedEvents)
	}
	wantMetric(t, "executions_total{executed}", testutil.ToFloat64(env.metrics.ExecutionsTotal.WithLabelValues("executed")), 1)
	wantMetric(t, "approvals_total{approved,api}", testutil.ToFloat64(env.metrics.ApprovalsTotal.WithLabelValues("approved", ApprovalSourceAPI)), 1)
}

func TestRejectThenApproveConflict(t *testing.T) {
	env := newTestEnv(t, false)
	msg := fixtureMessage(t, "action_reject_candidate.json")
	env.ingestFixture("action_reject_candidate.json", 2, 5)

	res, err := env.svc.Reject(context.Background(), msg.ActionID, "bob", "too risky without a change window")
	if err != nil {
		t.Fatalf("Reject: %v", err)
	}
	if res.Outcome != OutcomeRejected || res.Idempotent {
		t.Errorf("outcome/idempotent = %q/%v, want rejected/false", res.Outcome, res.Idempotent)
	}
	if got, want := transitionStrings(res.Transitions), []string{"pending_approval->rejected"}; !equalStrings(got, want) {
		t.Errorf("transitions = %v, want %v", got, want)
	}
	if res.Action.State != string(StateRejected) {
		t.Errorf("state = %q, want rejected", res.Action.State)
	}
	if res.Action.RejectReason != "too risky without a change window" || res.Action.DecisionNote != res.Action.RejectReason {
		t.Errorf("RejectReason/DecisionNote = %q/%q", res.Action.RejectReason, res.Action.DecisionNote)
	}
	if res.Action.DecidedBy != "bob" || res.Action.RejectedAt == nil {
		t.Errorf("DecidedBy/RejectedAt = %q/%v", res.Action.DecidedBy, res.Action.RejectedAt)
	}
	if res.Action.Execution != nil || env.exec.calls.Load() != 0 {
		t.Errorf("rejected action must not execute (execution=%v, calls=%d)", res.Action.Execution, env.exec.calls.Load())
	}

	events := auditForAction(t, env.store, msg.ActionID)
	if got, want := auditNames(events), []string{audit.EventProposed, audit.EventPendingApproval, audit.EventRejected}; !equalStrings(got, want) {
		t.Fatalf("audit events = %v, want %v", got, want)
	}
	rejected := events[2]
	if rejected.Actor != "bob" || rejected.FromState != string(StatePendingApproval) || rejected.ToState != string(StateRejected) {
		t.Errorf("rejected audit = %+v", rejected)
	}
	if rejected.Detail["source"] != ApprovalSourceAPI || rejected.Detail["reason"] != "too risky without a change window" {
		t.Errorf("rejected audit detail = %+v", rejected.Detail)
	}

	wantMetric(t, "approvals_total{rejected,api}", testutil.ToFloat64(env.metrics.ApprovalsTotal.WithLabelValues("rejected", ApprovalSourceAPI)), 1)
	wantMetric(t, "executions_total{executed}", testutil.ToFloat64(env.metrics.ExecutionsTotal.WithLabelValues("executed")), 0)
	wantMetric(t, "actions_total{rejected}", testutil.ToFloat64(env.metrics.ActionsTotal.WithLabelValues("rejected")), 1)

	// Rejecting again is idempotent.
	again, err := env.svc.Reject(context.Background(), msg.ActionID, "carol", "second click")
	if err != nil {
		t.Fatalf("second Reject: %v", err)
	}
	if again.Outcome != OutcomeAlreadyRejected || !again.Idempotent {
		t.Errorf("second outcome/idempotent = %q/%v, want already_rejected/true", again.Outcome, again.Idempotent)
	}
	if again.Action.DecidedBy != "bob" || again.Action.RejectReason != res.Action.RejectReason {
		t.Errorf("second reject changed the decision: %+v", again.Action)
	}
	if got := len(auditForAction(t, env.store, msg.ActionID)); got != 3 {
		t.Errorf("audit rows after second reject = %d, want 3", got)
	}
	wantMetric(t, "approvals_total{rejected,api} after second reject", testutil.ToFloat64(env.metrics.ApprovalsTotal.WithLabelValues("rejected", ApprovalSourceAPI)), 1)

	// A rejected action can never be approved afterwards.
	_, err = env.svc.Approve(context.Background(), msg.ActionID, "alice", "")
	if !errors.Is(err, ErrConflict) {
		t.Errorf("Approve on rejected action error = %v, want ErrConflict", err)
	}
	if got := env.getAction(msg.ActionID).State; got != string(StateRejected) {
		t.Errorf("state after rejected approve = %q, want rejected", got)
	}
	if env.exec.calls.Load() != 0 {
		t.Errorf("executor calls = %d, want 0", env.exec.calls.Load())
	}
}

func TestRejectExecutedActionConflicts(t *testing.T) {
	env := newTestEnv(t, false)
	msg := fixtureMessage(t, "action_pod_pending.json")
	env.ingestFixture("action_pod_pending.json", 0, 1)
	if _, err := env.svc.Approve(context.Background(), msg.ActionID, "alice", ""); err != nil {
		t.Fatalf("Approve: %v", err)
	}

	before := auditForAction(t, env.store, msg.ActionID)
	_, err := env.svc.Reject(context.Background(), msg.ActionID, "bob", "too late")
	if !errors.Is(err, ErrConflict) {
		t.Errorf("Reject on executed action error = %v, want ErrConflict", err)
	}
	if got := env.getAction(msg.ActionID).State; got != string(StateExecuted) {
		t.Errorf("state = %q, want executed", got)
	}
	if after := auditForAction(t, env.store, msg.ActionID); len(after) != len(before) {
		t.Errorf("audit rows changed on a conflicting reject: %d -> %d", len(before), len(after))
	}
	wantMetric(t, "approvals_total{rejected,api}", testutil.ToFloat64(env.metrics.ApprovalsTotal.WithLabelValues("rejected", ApprovalSourceAPI)), 0)
}

func TestDecisionOnMissingAction(t *testing.T) {
	env := newTestEnv(t, false)
	if _, err := env.svc.Approve(context.Background(), "does-not-exist", "alice", ""); !errors.Is(err, ErrNotFound) {
		t.Errorf("Approve missing error = %v, want ErrNotFound", err)
	}
	if _, err := env.svc.Reject(context.Background(), "does-not-exist", "alice", ""); !errors.Is(err, ErrNotFound) {
		t.Errorf("Reject missing error = %v, want ErrNotFound", err)
	}
	if _, err := env.svc.GetAction(context.Background(), "does-not-exist"); !errors.Is(err, ErrNotFound) {
		t.Errorf("GetAction missing error = %v, want ErrNotFound", err)
	}
	wantMetric(t, "duplicates_total", testutil.ToFloat64(env.metrics.DuplicatesTotal), 0)
	wantMetric(t, "approvals_total{approved,api}", testutil.ToFloat64(env.metrics.ApprovalsTotal.WithLabelValues("approved", ApprovalSourceAPI)), 0)
}

func TestIngestDuplicateDeliveryIsNoop(t *testing.T) {
	env := newTestEnv(t, false)
	msg := fixtureMessage(t, "action_pod_pending.json")
	raw := readFixture(t, "action_pod_pending.json")

	first, err := env.svc.Ingest(context.Background(), msg, raw, testMeta(0, 1))
	if err != nil {
		t.Fatalf("first Ingest: %v", err)
	}
	if !first.Created || first.Duplicate {
		t.Fatalf("first Created/Duplicate = %v/%v, want true/false", first.Created, first.Duplicate)
	}

	// Redelivery while the action is still pending: duplicate, no state change,
	// still awaiting approval.
	dup, err := env.svc.Ingest(context.Background(), msg, raw, testMeta(0, 2))
	if err != nil {
		t.Fatalf("duplicate Ingest: %v", err)
	}
	if dup.Created || !dup.Duplicate {
		t.Errorf("duplicate Created/Duplicate = %v/%v, want false/true", dup.Created, dup.Duplicate)
	}
	if dup.Action.State != string(StatePendingApproval) || len(dup.Transitions) != 0 {
		t.Errorf("duplicate state/transitions = %q/%v, want pending_approval/none", dup.Action.State, dup.Transitions)
	}
	if env.exec.calls.Load() != 0 {
		t.Errorf("executor calls = %d, want 0", env.exec.calls.Load())
	}
	wantMetric(t, "duplicates_total", testutil.ToFloat64(env.metrics.DuplicatesTotal), 1)
	wantMetric(t, "actions_total{pending_approval}", testutil.ToFloat64(env.metrics.ActionsTotal.WithLabelValues("pending_approval")), 1)
	wantMetric(t, "actions_total{proposed}", testutil.ToFloat64(env.metrics.ActionsTotal.WithLabelValues("proposed")), 1)

	events := auditForAction(t, env.store, msg.ActionID)
	if got, want := auditNames(events), []string{audit.EventProposed, audit.EventPendingApproval, audit.EventDuplicateDelivery}; !equalStrings(got, want) {
		t.Fatalf("audit events = %v, want %v", got, want)
	}
	dupEv := events[2]
	if dupEv.Actor != audit.ActorSystem || dupEv.FromState != "" || dupEv.ToState != "" {
		t.Errorf("duplicate audit = %+v", dupEv)
	}
	if dupEv.Detail["topic"] != "actions_test" || dupEv.Detail["offset"] != int64(2) || dupEv.Detail["state"] != string(StatePendingApproval) {
		t.Errorf("duplicate audit detail = %+v", dupEv.Detail)
	}

	// Approve, then redeliver again: the executed action stays executed and the
	// simulation must not run a second time.
	if _, err := env.svc.Approve(context.Background(), msg.ActionID, "alice", ""); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	executedAt := *env.getAction(msg.ActionID).ExecutedAt

	dupAfter, err := env.svc.Ingest(context.Background(), msg, raw, testMeta(0, 3))
	if err != nil {
		t.Fatalf("duplicate after execution: %v", err)
	}
	if !dupAfter.Duplicate || dupAfter.Action.State != string(StateExecuted) {
		t.Errorf("duplicate after execution = duplicate:%v state:%q", dupAfter.Duplicate, dupAfter.Action.State)
	}
	if env.exec.calls.Load() != 1 {
		t.Errorf("executor calls = %d, want 1 (duplicate must not execute again)", env.exec.calls.Load())
	}
	rec := env.getAction(msg.ActionID)
	if rec.ExecutedAt == nil || !rec.ExecutedAt.Equal(executedAt) {
		t.Errorf("ExecutedAt moved from %v to %v", executedAt, rec.ExecutedAt)
	}
	wantMetric(t, "duplicates_total after executed duplicate", testutil.ToFloat64(env.metrics.DuplicatesTotal), 2)
	wantMetric(t, "executions_total{executed}", testutil.ToFloat64(env.metrics.ExecutionsTotal.WithLabelValues("executed")), 1)
	wantMetric(t, "actions_total{executed}", testutil.ToFloat64(env.metrics.ActionsTotal.WithLabelValues("executed")), 1)

	events = auditForAction(t, env.store, msg.ActionID)
	if got, want := auditNames(events), []string{
		audit.EventProposed, audit.EventPendingApproval, audit.EventDuplicateDelivery,
		audit.EventApproved, audit.EventExecuted, audit.EventDuplicateDelivery,
	}; !equalStrings(got, want) {
		t.Errorf("audit events = %v, want %v", got, want)
	}
	if events[5].Detail["state"] != string(StateExecuted) {
		t.Errorf("post-execution duplicate detail = %+v", events[5].Detail)
	}
}

func TestIngestAutoApproveMode(t *testing.T) {
	env := newTestEnv(t, true)
	msg := fixtureMessage(t, "action_pod_pending.json") // requires_approval=true

	res := env.ingestFixture("action_pod_pending.json", 0, 1)
	if !res.Created || res.Duplicate {
		t.Fatalf("Created/Duplicate = %v/%v", res.Created, res.Duplicate)
	}
	if got, want := transitionStrings(res.Transitions), []string{"->proposed", "proposed->approved", "approved->executed"}; !equalStrings(got, want) {
		t.Errorf("transitions = %v, want %v", got, want)
	}
	if res.Action.State != string(StateExecuted) {
		t.Fatalf("state = %q, want executed (auto-approve mode)", res.Action.State)
	}
	if !res.Action.RequiresApproval || !res.Action.AutoApproved {
		t.Errorf("RequiresApproval/AutoApproved = %v/%v, want true/true", res.Action.RequiresApproval, res.Action.AutoApproved)
	}
	if res.Action.ApprovalSource != ApprovalSourceAuto || res.Action.DecidedBy != audit.ActorAutoApprove {
		t.Errorf("ApprovalSource/DecidedBy = %q/%q, want auto/auto-approve", res.Action.ApprovalSource, res.Action.DecidedBy)
	}
	if res.Action.DecisionNote != "EXECUTOR_AUTO_APPROVE=true" {
		t.Errorf("DecisionNote = %q", res.Action.DecisionNote)
	}
	if env.exec.calls.Load() != 1 || res.Action.Execution == nil || !res.Action.Execution.Simulated {
		t.Errorf("execution missing or wrong (calls=%d execution=%+v)", env.exec.calls.Load(), res.Action.Execution)
	}

	events := auditForAction(t, env.store, msg.ActionID)
	if got, want := auditNames(events), []string{audit.EventProposed, audit.EventApproved, audit.EventExecuted}; !equalStrings(got, want) {
		t.Fatalf("audit events = %v, want %v", got, want)
	}
	if events[1].Actor != audit.ActorAutoApprove || events[1].Detail["source"] != ApprovalSourceAuto {
		t.Errorf("auto-approved audit = %+v detail=%+v", events[1], events[1].Detail)
	}
	if events[2].Actor != audit.ActorExecutor {
		t.Errorf("executed audit actor = %q", events[2].Actor)
	}

	wantMetric(t, "approvals_total{approved,auto}", testutil.ToFloat64(env.metrics.ApprovalsTotal.WithLabelValues("approved", ApprovalSourceAuto)), 1)
	wantMetric(t, "approvals_total{approved,api}", testutil.ToFloat64(env.metrics.ApprovalsTotal.WithLabelValues("approved", ApprovalSourceAPI)), 0)
	wantMetric(t, "executions_total{executed}", testutil.ToFloat64(env.metrics.ExecutionsTotal.WithLabelValues("executed")), 1)

	// Duplicate delivery in auto-approve mode must not execute again.
	dup, err := env.svc.Ingest(context.Background(), msg, readFixture(t, "action_pod_pending.json"), testMeta(0, 2))
	if err != nil {
		t.Fatalf("duplicate Ingest: %v", err)
	}
	if !dup.Duplicate || dup.Action.State != string(StateExecuted) || env.exec.calls.Load() != 1 {
		t.Errorf("duplicate handling: duplicate=%v state=%q calls=%d", dup.Duplicate, dup.Action.State, env.exec.calls.Load())
	}
	wantMetric(t, "duplicates_total", testutil.ToFloat64(env.metrics.DuplicatesTotal), 1)

	// A later approve/reject on the auto-executed action is a no-op/conflict.
	app, err := env.svc.Approve(context.Background(), msg.ActionID, "alice", "")
	if err != nil || app.Outcome != OutcomeAlreadyExecuted || !app.Idempotent {
		t.Errorf("Approve after auto-execution = %+v, %v", app.Outcome, err)
	}
	if _, err := env.svc.Reject(context.Background(), msg.ActionID, "alice", ""); !errors.Is(err, ErrConflict) {
		t.Errorf("Reject after auto-execution error = %v, want ErrConflict", err)
	}
}

func TestIngestWithoutApprovalPolicyAutoExecutes(t *testing.T) {
	env := newTestEnv(t, false) // EXECUTOR_AUTO_APPROVE=false
	msg := fixtureMessage(t, "action_no_approval.json")

	res := env.ingestFixture("action_no_approval.json", 0, 1)
	if res.Action.State != string(StateExecuted) {
		t.Fatalf("state = %q, want executed (requires_approval=false policy)", res.Action.State)
	}
	if got, want := transitionStrings(res.Transitions), []string{"->proposed", "proposed->approved", "approved->executed"}; !equalStrings(got, want) {
		t.Errorf("transitions = %v, want %v", got, want)
	}
	if res.Action.RequiresApproval {
		t.Error("RequiresApproval = true, want effective false")
	}
	if !res.Action.AutoApproved || res.Action.ApprovalSource != ApprovalSourcePolicy || res.Action.DecidedBy != audit.ActorPolicy {
		t.Errorf("auto/policy fields = %v/%q/%q", res.Action.AutoApproved, res.Action.ApprovalSource, res.Action.DecidedBy)
	}
	if env.exec.calls.Load() != 1 {
		t.Errorf("executor calls = %d, want 1", env.exec.calls.Load())
	}
	events := auditForAction(t, env.store, msg.ActionID)
	if got, want := auditNames(events), []string{audit.EventProposed, audit.EventApproved, audit.EventExecuted}; !equalStrings(got, want) {
		t.Errorf("audit events = %v, want %v", got, want)
	}
	if events[1].Actor != audit.ActorPolicy || events[1].Detail["source"] != ApprovalSourcePolicy {
		t.Errorf("policy-approved audit = %+v detail=%+v", events[1], events[1].Detail)
	}
	wantMetric(t, "approvals_total{approved,policy}", testutil.ToFloat64(env.metrics.ApprovalsTotal.WithLabelValues("approved", ApprovalSourcePolicy)), 1)
	wantMetric(t, "approvals_total{approved,auto}", testutil.ToFloat64(env.metrics.ApprovalsTotal.WithLabelValues("approved", ApprovalSourceAuto)), 0)
}

func TestExecutionFailureMarksFailed(t *testing.T) {
	env := newTestEnv(t, false)
	env.exec.fail = errors.New("simulated executor exploded")
	msg := fixtureMessage(t, "action_pod_pending.json")
	env.ingestFixture("action_pod_pending.json", 0, 1)

	res, err := env.svc.Approve(context.Background(), msg.ActionID, "alice", "")
	if err != nil {
		t.Fatalf("Approve: %v", err)
	}
	if res.Outcome != OutcomeFailed || res.Idempotent {
		t.Errorf("outcome/idempotent = %q/%v, want failed/false", res.Outcome, res.Idempotent)
	}
	if got, want := transitionStrings(res.Transitions), []string{"pending_approval->approved", "approved->failed"}; !equalStrings(got, want) {
		t.Errorf("transitions = %v, want %v", got, want)
	}
	if res.Action.State != string(StateFailed) {
		t.Errorf("state = %q, want failed", res.Action.State)
	}
	if res.Action.Execution != nil {
		t.Errorf("Execution = %+v, want nil on failure", res.Action.Execution)
	}
	if res.Action.FailureReason != "simulated executor exploded" {
		t.Errorf("FailureReason = %q", res.Action.FailureReason)
	}
	if res.Action.FailedAt == nil || res.Action.ExecutedAt != nil {
		t.Errorf("FailedAt/ExecutedAt = %v/%v", res.Action.FailedAt, res.Action.ExecutedAt)
	}
	if env.exec.calls.Load() != 1 {
		t.Errorf("executor calls = %d, want 1", env.exec.calls.Load())
	}
	events := auditForAction(t, env.store, msg.ActionID)
	if got, want := auditNames(events), []string{audit.EventProposed, audit.EventPendingApproval, audit.EventApproved, audit.EventFailed}; !equalStrings(got, want) {
		t.Errorf("audit events = %v, want %v", got, want)
	}
	failed := events[3]
	if failed.Actor != audit.ActorExecutor || failed.Detail["error"] != "simulated executor exploded" {
		t.Errorf("failed audit = %+v detail=%+v", failed, failed.Detail)
	}
	wantMetric(t, "executions_total{failed}", testutil.ToFloat64(env.metrics.ExecutionsTotal.WithLabelValues("failed")), 1)
	wantMetric(t, "executions_total{executed}", testutil.ToFloat64(env.metrics.ExecutionsTotal.WithLabelValues("executed")), 0)
	wantMetric(t, "approvals_total{approved,api}", testutil.ToFloat64(env.metrics.ApprovalsTotal.WithLabelValues("approved", ApprovalSourceAPI)), 1)

	// failed is terminal: re-approving does not retry execution.
	again, err := env.svc.Approve(context.Background(), msg.ActionID, "alice", "")
	if err != nil {
		t.Fatalf("second Approve: %v", err)
	}
	if again.Outcome != OutcomeAlreadyFailed || !again.Idempotent {
		t.Errorf("second outcome/idempotent = %q/%v, want already_failed/true", again.Outcome, again.Idempotent)
	}
	if env.exec.calls.Load() != 1 {
		t.Errorf("executor calls after re-approve = %d, want 1", env.exec.calls.Load())
	}
	if got := len(auditForAction(t, env.store, msg.ActionID)); got != 4 {
		t.Errorf("audit rows after re-approve = %d, want 4", got)
	}
	if _, err := env.svc.Reject(context.Background(), msg.ActionID, "bob", ""); !errors.Is(err, ErrConflict) {
		t.Errorf("Reject on failed action error = %v, want ErrConflict", err)
	}
}

func TestAutoApproveExecutionFailureIsPersisted(t *testing.T) {
	env := newTestEnv(t, true)
	env.exec.fail = errors.New("auto simulation bomb")
	msg := fixtureMessage(t, "action_pod_pending.json")
	res := env.ingestFixture("action_pod_pending.json", 0, 1)

	if res.Action.State != string(StateFailed) {
		t.Fatalf("state = %q, want failed", res.Action.State)
	}
	if !res.Action.AutoApproved || res.Action.ApprovalSource != ApprovalSourceAuto {
		t.Errorf("auto/policy fields = %v/%q", res.Action.AutoApproved, res.Action.ApprovalSource)
	}
	if res.Action.FailureReason != "auto simulation bomb" || res.Action.Execution != nil {
		t.Errorf("failure fields = %q / %+v", res.Action.FailureReason, res.Action.Execution)
	}
	events := auditForAction(t, env.store, msg.ActionID)
	if got, want := auditNames(events), []string{audit.EventProposed, audit.EventApproved, audit.EventFailed}; !equalStrings(got, want) {
		t.Errorf("audit events = %v, want %v", got, want)
	}
	if env.exec.calls.Load() != 1 {
		t.Errorf("executor calls = %d, want 1", env.exec.calls.Load())
	}
	wantMetric(t, "approvals_total{approved,auto}", testutil.ToFloat64(env.metrics.ApprovalsTotal.WithLabelValues("approved", ApprovalSourceAuto)), 1)
	wantMetric(t, "executions_total{failed}", testutil.ToFloat64(env.metrics.ExecutionsTotal.WithLabelValues("failed")), 1)
}

// TestApproveRecoveryCompletesExecutionOnce covers a row left in the transient
// approved state (normally impossible because approval and execution commit in
// one transaction): a repeated approve completes execution at most once and
// does not count a second approval decision.
func TestApproveRecoveryCompletesExecutionOnce(t *testing.T) {
	env := newTestEnv(t, false)
	msg := fixtureMessage(t, "action_pod_pending.json")
	env.ingestFixture("action_pod_pending.json", 0, 1)

	now := env.clock.Now()
	if err := env.store.WithTx(context.Background(), func(tx Tx) error {
		rec, err := tx.GetAction(context.Background(), msg.ActionID)
		if err != nil {
			return err
		}
		rec.State = string(StateApproved)
		rec.ApprovedAt = &now
		rec.UpdatedAt = now
		rec.DecidedBy = "previous-approver"
		rec.ApprovalSource = ApprovalSourceAPI
		return tx.UpdateAction(context.Background(), rec)
	}); err != nil {
		t.Fatalf("seed approved row: %v", err)
	}

	res, err := env.svc.Approve(context.Background(), msg.ActionID, "alice", "")
	if err != nil {
		t.Fatalf("Approve: %v", err)
	}
	if res.Outcome != OutcomeExecuted || !res.Idempotent {
		t.Errorf("outcome/idempotent = %q/%v, want executed/true", res.Outcome, res.Idempotent)
	}
	if got, want := transitionStrings(res.Transitions), []string{"approved->executed"}; !equalStrings(got, want) {
		t.Errorf("transitions = %v, want %v", got, want)
	}
	if env.exec.calls.Load() != 1 {
		t.Errorf("executor calls = %d, want 1", env.exec.calls.Load())
	}
	if res.Action.DecidedBy != "previous-approver" {
		t.Errorf("DecidedBy = %q, want the original approver to stand", res.Action.DecidedBy)
	}
	// No new approval decision was recorded, only the execution.
	wantMetric(t, "approvals_total{approved,api}", testutil.ToFloat64(env.metrics.ApprovalsTotal.WithLabelValues("approved", ApprovalSourceAPI)), 0)
	wantMetric(t, "executions_total{executed}", testutil.ToFloat64(env.metrics.ExecutionsTotal.WithLabelValues("executed")), 1)

	// A further approve must not execute again.
	if _, err := env.svc.Approve(context.Background(), msg.ActionID, "alice", ""); err != nil {
		t.Fatalf("second Approve: %v", err)
	}
	if env.exec.calls.Load() != 1 {
		t.Errorf("executor calls after recovery + repeat = %d, want 1", env.exec.calls.Load())
	}
}

func TestCancelledContextDoesNotChangeState(t *testing.T) {
	env := newTestEnv(t, false)
	msg := fixtureMessage(t, "action_pod_pending.json")
	env.ingestFixture("action_pod_pending.json", 0, 1)
	before := auditForAction(t, env.store, msg.ActionID)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := env.svc.Approve(ctx, msg.ActionID, "alice", ""); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled Approve error = %v, want context.Canceled", err)
	}
	if _, err := env.svc.Reject(ctx, msg.ActionID, "alice", ""); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled Reject error = %v, want context.Canceled", err)
	}
	if _, err := env.svc.Ingest(ctx, fixtureMessage(t, "action_no_approval.json"), readFixture(t, "action_no_approval.json"), testMeta(0, 2)); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled Ingest error = %v, want context.Canceled", err)
	}
	if got := env.getAction(msg.ActionID).State; got != string(StatePendingApproval) {
		t.Errorf("state = %q, want pending_approval", got)
	}
	if after := auditForAction(t, env.store, msg.ActionID); len(after) != len(before) {
		t.Errorf("audit rows changed: %d -> %d", len(before), len(after))
	}
	if env.exec.calls.Load() != 0 {
		t.Errorf("executor calls = %d, want 0", env.exec.calls.Load())
	}
	if _, err := env.store.GetAction(context.Background(), fixtureMessage(t, "action_no_approval.json").ActionID); !errors.Is(err, ErrNotFound) {
		t.Errorf("cancelled ingest created an action: %v", err)
	}
}

func TestListActionsFilteringAndOrdering(t *testing.T) {
	env := newTestEnv(t, false)
	env.ingestFixture("action_reject_candidate.json", 0, 1) // oldest, will be rejected
	env.ingestFixture("action_pod_pending.json", 0, 2)      // middle, will be executed
	env.ingestFixture("action_no_approval.json", 0, 3)      // newest, auto-executed by policy

	if _, err := env.svc.Reject(context.Background(), "7bcf8e22-d453-5384-b27c-28846ed7b634", "bob", "no"); err != nil {
		t.Fatalf("Reject: %v", err)
	}
	if _, err := env.svc.Approve(context.Background(), "937a9058-e076-588e-8e65-27d72ef3dc7e", "alice", ""); err != nil {
		t.Fatalf("Approve: %v", err)
	}

	ctx := context.Background()

	all, err := env.svc.ListActions(ctx, "", 0)
	if err != nil {
		t.Fatalf("ListActions all: %v", err)
	}
	wantOrder := []string{
		"72abe9d1-d211-57b6-bafa-a0580dd30cbe", // created 3rd
		"937a9058-e076-588e-8e65-27d72ef3dc7e", // created 2nd
		"7bcf8e22-d453-5384-b27c-28846ed7b634", // created 1st
	}
	if len(all) != len(wantOrder) {
		t.Fatalf("ListActions all returned %d rows, want %d", len(all), len(wantOrder))
	}
	for i, want := range wantOrder {
		if all[i].ActionID != want {
			t.Errorf("all[%d].action_id = %q, want %q (newest first)", i, all[i].ActionID, want)
		}
	}

	executed, err := env.svc.ListActions(ctx, string(StateExecuted), 0)
	if err != nil {
		t.Fatalf("ListActions executed: %v", err)
	}
	if len(executed) != 2 || executed[0].ActionID != wantOrder[0] || executed[1].ActionID != wantOrder[1] {
		t.Errorf("executed actions = %v", ids(executed))
	}
	for _, rec := range executed {
		if rec.State != string(StateExecuted) {
			t.Errorf("filter returned state %q", rec.State)
		}
	}

	rejected, err := env.svc.ListActions(ctx, string(StateRejected), 0)
	if err != nil {
		t.Fatalf("ListActions rejected: %v", err)
	}
	if len(rejected) != 1 || rejected[0].ActionID != wantOrder[2] {
		t.Errorf("rejected actions = %v", ids(rejected))
	}

	pending, err := env.svc.ListActions(ctx, string(StatePendingApproval), 0)
	if err != nil {
		t.Fatalf("ListActions pending: %v", err)
	}
	if len(pending) != 0 {
		t.Errorf("pending actions = %v, want none", ids(pending))
	}

	limited, err := env.svc.ListActions(ctx, "", 1)
	if err != nil {
		t.Fatalf("ListActions limit 1: %v", err)
	}
	if len(limited) != 1 || limited[0].ActionID != wantOrder[0] {
		t.Errorf("limited actions = %v, want newest only", ids(limited))
	}

	if _, err := env.svc.ListActions(ctx, "bogus", 0); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("ListActions invalid state error = %v, want ErrInvalidArgument", err)
	}
	if got, err := env.svc.ListActions(ctx, "", 10000); err != nil || len(got) != 3 {
		t.Errorf("ListActions large limit = %d rows, %v", len(got), err)
	}
}

func ids(records []ActionRecord) []string {
	out := make([]string, len(records))
	for i, rec := range records {
		out[i] = rec.ActionID
	}
	return out
}

func TestListAuditFilteringAndOrdering(t *testing.T) {
	env := newTestEnv(t, false)
	env.ingestFixture("action_reject_candidate.json", 0, 1)
	env.ingestFixture("action_pod_pending.json", 0, 2)
	if _, err := env.svc.Reject(context.Background(), "7bcf8e22-d453-5384-b27c-28846ed7b634", "bob", "no"); err != nil {
		t.Fatalf("Reject: %v", err)
	}
	if _, err := env.svc.Approve(context.Background(), "937a9058-e076-588e-8e65-27d72ef3dc7e", "alice", ""); err != nil {
		t.Fatalf("Approve: %v", err)
	}

	ctx := context.Background()

	all, err := env.svc.ListAudit(ctx, audit.Filter{})
	if err != nil {
		t.Fatalf("ListAudit: %v", err)
	}
	// 4 transitions for pod_pending (proposed, pending, approved, executed) and
	// 3 for the rejected action (proposed, pending, rejected) = 7 events,
	// newest first.
	if len(all) != 7 {
		t.Fatalf("audit events = %d, want 7", len(all))
	}
	for i := 1; i < len(all); i++ {
		if all[i-1].ID <= all[i].ID {
			t.Errorf("audit not newest-first: ids[%d]=%d ids[%d]=%d", i-1, all[i-1].ID, i, all[i].ID)
		}
	}
	if all[0].Event != audit.EventExecuted {
		t.Errorf("newest event = %q, want executed", all[0].Event)
	}

	podID := "937a9058-e076-588e-8e65-27d72ef3dc7e"
	podEvents, err := env.svc.ListAudit(ctx, audit.Filter{ActionID: podID})
	if err != nil {
		t.Fatalf("ListAudit by action: %v", err)
	}
	if got, want := auditNames(podEvents), []string{audit.EventExecuted, audit.EventApproved, audit.EventPendingApproval, audit.EventProposed}; !equalStrings(got, want) {
		t.Errorf("pod_pending audit names = %v, want %v (newest first)", got, want)
	}

	executed, err := env.svc.ListAudit(ctx, audit.Filter{Event: audit.EventExecuted})
	if err != nil {
		t.Fatalf("ListAudit by event: %v", err)
	}
	if len(executed) != 1 || executed[0].ActionID != podID {
		t.Errorf("executed events = %+v", executed)
	}

	limited, err := env.svc.ListAudit(ctx, audit.Filter{Limit: 2})
	if err != nil {
		t.Fatalf("ListAudit limit: %v", err)
	}
	if len(limited) != 2 || limited[0].ID != all[0].ID || limited[1].ID != all[1].ID {
		t.Errorf("limited audit = %+v", limited)
	}

	if _, err := env.svc.ListAudit(ctx, audit.Filter{Event: "nope"}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("ListAudit invalid event error = %v, want ErrInvalidArgument", err)
	}
	if got, err := env.svc.ListAudit(ctx, audit.Filter{Limit: 100000}); err != nil || len(got) != 7 {
		t.Errorf("ListAudit large limit = %d rows, %v", len(got), err)
	}
}

func TestRefreshGauges(t *testing.T) {
	env := newTestEnv(t, false)
	env.ingestFixture("action_reject_candidate.json", 0, 1)
	env.ingestFixture("action_pod_pending.json", 0, 2)
	if _, err := env.svc.Approve(context.Background(), "937a9058-e076-588e-8e65-27d72ef3dc7e", "alice", ""); err != nil {
		t.Fatalf("Approve: %v", err)
	}

	// A restarted process has fresh metrics; RefreshGauges restores the current
	// counts from persisted state.
	m2 := NewMetrics()
	svc2 := NewService(env.store, nil, m2, ServiceConfig{Now: env.clock.Now}, discardLogger())
	if err := svc2.RefreshGauges(context.Background()); err != nil {
		t.Fatalf("RefreshGauges: %v", err)
	}
	wantMetric(t, "current{executed}", testutil.ToFloat64(m2.ActionsCurrent.WithLabelValues("executed")), 1)
	wantMetric(t, "current{pending_approval}", testutil.ToFloat64(m2.ActionsCurrent.WithLabelValues("pending_approval")), 1)
	wantMetric(t, "current{rejected}", testutil.ToFloat64(m2.ActionsCurrent.WithLabelValues("rejected")), 0)
	wantMetric(t, "current{proposed}", testutil.ToFloat64(m2.ActionsCurrent.WithLabelValues("proposed")), 0)
	wantMetric(t, "current{approved}", testutil.ToFloat64(m2.ActionsCurrent.WithLabelValues("approved")), 0)
	wantMetric(t, "current{failed}", testutil.ToFloat64(m2.ActionsCurrent.WithLabelValues("failed")), 0)
}

func TestClampLimitAndParseLimit(t *testing.T) {
	cases := []struct {
		limit, want int
	}{
		{0, DefaultActionsLimit},
		{-5, DefaultActionsLimit},
		{1, 1},
		{DefaultActionsLimit, DefaultActionsLimit},
		{MaxActionsLimit, MaxActionsLimit},
		{MaxActionsLimit + 1, MaxActionsLimit},
	}
	for _, tc := range cases {
		if got := clampLimit(tc.limit, DefaultActionsLimit, MaxActionsLimit); got != tc.want {
			t.Errorf("clampLimit(%d) = %d, want %d", tc.limit, got, tc.want)
		}
	}

	parseCases := []struct {
		raw     string
		want    int
		wantErr bool
	}{
		{"", DefaultAuditLimit, false},
		{"25", 25, false},
		{"99999", MaxAuditLimit, false},
		{"0", 0, true},
		{"-1", 0, true},
		{"abc", 0, true},
		{"1.5", 0, true},
	}
	for _, tc := range parseCases {
		got, err := parseLimit(tc.raw, DefaultAuditLimit, MaxAuditLimit)
		if tc.wantErr {
			if err == nil {
				t.Errorf("parseLimit(%q) = %d, want error", tc.raw, got)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Errorf("parseLimit(%q) = %d, %v; want %d, nil", tc.raw, got, err, tc.want)
		}
	}
}

// TestClockOrdering makes sure the deterministic test clock really advances;
// several ordering assertions above rely on it.
func TestClockOrdering(t *testing.T) {
	clock := newFakeClock()
	first := clock.Now()
	second := clock.Now()
	if !second.After(first) {
		t.Fatalf("clock did not advance: %v then %v", first, second)
	}
	if d := second.Sub(first); d != time.Second {
		t.Errorf("clock step = %v, want 1s", d)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
