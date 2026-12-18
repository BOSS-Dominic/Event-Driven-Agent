package executor

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestSimulatedExecutorRecordsProposedActions(t *testing.T) {
	fixed := time.Date(2026, 12, 18, 15, 30, 0, 0, time.UTC)
	exec := &SimulatedExecutor{now: func() time.Time { return fixed }}

	rec := ActionRecord{
		ActionID:   "act-1",
		IncidentID: "inc-1",
		ProposedActions: []ProposedAction{
			{Action: "update nodeSelector", Target: "deployment/faults/pending-selector", Reason: "match an available worker"},
			{Action: "restart pod"},
		},
	}

	res, err := exec.Execute(context.Background(), rec)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if !res.Simulated {
		t.Error("Simulated = false, want true")
	}
	if !res.StartedAt.Equal(fixed) || !res.CompletedAt.Equal(fixed) {
		t.Errorf("timestamps = %v/%v, want %v", res.StartedAt, res.CompletedAt, fixed)
	}
	if !strings.Contains(res.Summary, "simulated 2 proposed action(s) for incident inc-1") {
		t.Errorf("Summary = %q", res.Summary)
	}
	if !strings.Contains(res.Summary, "no Kubernetes or external change was made") {
		t.Errorf("Summary = %q, want an explicit no-change statement", res.Summary)
	}
	if len(res.Actions) != 2 {
		t.Fatalf("Actions = %d, want 2", len(res.Actions))
	}

	first := res.Actions[0]
	if first.Index != 0 || first.Action != "update nodeSelector" || first.Target != "deployment/faults/pending-selector" || first.Reason != "match an available worker" {
		t.Errorf("first step = %+v", first)
	}
	wantFirst := `simulated: would apply "update nodeSelector" to deployment/faults/pending-selector; no change was made`
	if first.Result != wantFirst {
		t.Errorf("first step result = %q, want %q", first.Result, wantFirst)
	}

	second := res.Actions[1]
	if second.Index != 1 || second.Action != "restart pod" || second.Target != "" {
		t.Errorf("second step = %+v", second)
	}
	wantSecond := `simulated: would apply "restart pod" to (unspecified target); no change was made`
	if second.Result != wantSecond {
		t.Errorf("second step result = %q, want %q", second.Result, wantSecond)
	}
}

func TestSimulatedExecutorEmptyActions(t *testing.T) {
	exec := &SimulatedExecutor{now: func() time.Time { return time.Date(2026, 12, 18, 15, 30, 0, 0, time.UTC) }}
	res, err := exec.Execute(context.Background(), ActionRecord{IncidentID: "inc-empty"})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.Actions == nil || len(res.Actions) != 0 {
		t.Errorf("Actions = %#v, want non-nil empty slice", res.Actions)
	}
	if !strings.Contains(res.Summary, "simulated 0 proposed action(s) for incident inc-empty") {
		t.Errorf("Summary = %q", res.Summary)
	}
}

func TestSimulatedExecutorCancelledContext(t *testing.T) {
	exec := NewSimulatedExecutor()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := exec.Execute(ctx, ActionRecord{IncidentID: "inc-1"}); !errors.Is(err, context.Canceled) {
		t.Errorf("Execute error = %v, want context.Canceled", err)
	}
}
