package executor

import (
	"context"
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestMetricsExposeRequiredSeriesAtZero(t *testing.T) {
	m := NewMetrics()

	families, err := m.Registry.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	names := make(map[string]bool, len(families))
	for _, f := range families {
		names[f.GetName()] = true
	}
	for _, required := range []string{
		"edap_executor_actions_total",
		"edap_executor_actions_current",
		"edap_executor_duplicates_total",
		"edap_executor_approvals_total",
		"edap_executor_executions_total",
		"edap_executor_dead_letters_total",
		"edap_executor_retries_total",
	} {
		if !names[required] {
			t.Errorf("required metric family %q is not registered", required)
		}
	}

	// Every state series exists at zero before the first action, so dashboards
	// do not see gaps after startup.
	for _, st := range States {
		if got := testutil.ToFloat64(m.ActionsTotal.WithLabelValues(string(st))); got != 0 {
			t.Errorf("actions_total{state=%q} = %v, want 0", st, got)
		}
		if got := testutil.ToFloat64(m.ActionsCurrent.WithLabelValues(string(st))); got != 0 {
			t.Errorf("actions_current{state=%q} = %v, want 0", st, got)
		}
	}
	if got := testutil.ToFloat64(m.DuplicatesTotal); got != 0 {
		t.Errorf("duplicates_total = %v, want 0", got)
	}
	for _, decision := range []string{"approved", "rejected"} {
		for _, source := range []string{ApprovalSourceAPI, ApprovalSourcePolicy, ApprovalSourceAuto} {
			if got := testutil.ToFloat64(m.ApprovalsTotal.WithLabelValues(decision, source)); got != 0 {
				t.Errorf("approvals_total{decision=%q,source=%q} = %v, want 0", decision, source, got)
			}
		}
	}
}

func TestMetricsReflectStateMachine(t *testing.T) {
	env := newTestEnv(t, false)
	raw := readFixture(t, "action_pod_pending.json")
	msg := fixtureMessage(t, "action_pod_pending.json")

	if _, err := env.svc.Ingest(context.Background(), msg, raw, testMeta(0, 1)); err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	// A duplicate delivery increments duplicates_total only.
	if _, err := env.svc.Ingest(context.Background(), msg, raw, testMeta(0, 2)); err != nil {
		t.Fatalf("duplicate Ingest: %v", err)
	}
	if _, err := env.svc.Approve(context.Background(), msg.ActionID, "alice", "ok"); err != nil {
		t.Fatalf("Approve: %v", err)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/metrics", nil)
	env.metrics.Handler().ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("/metrics status = %d", rec.Code)
	}
	body, err := io.ReadAll(rec.Body)
	if err != nil {
		t.Fatalf("read /metrics: %v", err)
	}
	text := string(body)

	for _, line := range []string{
		`edap_executor_actions_total{state="proposed"} 1`,
		`edap_executor_actions_total{state="pending_approval"} 1`,
		`edap_executor_actions_total{state="approved"} 1`,
		`edap_executor_actions_total{state="executed"} 1`,
		`edap_executor_actions_total{state="rejected"} 0`,
		`edap_executor_actions_total{state="failed"} 0`,
		`edap_executor_actions_current{state="executed"} 1`,
		`edap_executor_actions_current{state="pending_approval"} 0`,
		`edap_executor_duplicates_total 1`,
		`edap_executor_approvals_total{decision="approved",source="api"} 1`,
		`edap_executor_approvals_total{decision="rejected",source="api"} 0`,
		`edap_executor_executions_total{result="executed"} 1`,
		`edap_executor_executions_total{result="failed"} 0`,
		`edap_executor_dead_letters_total 0`,
		`edap_executor_retries_total 0`,
	} {
		if !strings.Contains(text, line) {
			t.Errorf("/metrics output is missing %q", line)
		}
	}
}
