package executor

import (
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestMetricsExposeRemediationSeries(t *testing.T) {
	m := NewMetrics()

	// Plain counters and the rollback-rate gauge are visible at zero before the
	// first action.
	m.ObserveOperations([]string{OperationPatch}, OperationResultVerified, true)
	m.ObserveOperations([]string{OperationRollback}, OperationResultVerified, true)
	m.ObserveVerification(2*time.Second, true)
	m.ObserveMTTR(30 * time.Second)

	families, err := m.Registry.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	names := make(map[string]bool, len(families))
	for _, f := range families {
		names[f.GetName()] = true
	}
	for _, required := range []string{
		"edap_executor_operations_total",
		"edap_executor_policy_denied_total",
		"edap_executor_verification_seconds",
		"edap_executor_verification_failures_total",
		"edap_executor_mttr_seconds",
		"edap_executor_rollbacks_total",
		"edap_executor_rollback_rate",
	} {
		if !names[required] {
			t.Errorf("required metric family %q is not registered/exposed", required)
		}
	}

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if rec.Code != 200 {
		t.Fatalf("/metrics status = %d", rec.Code)
	}
	body, _ := io.ReadAll(rec.Body)
	text := string(body)
	for _, line := range []string{
		`edap_executor_operations_total{operation="patch_resources",result="verified"} 1`,
		`edap_executor_operations_total{operation="rollback_deployment",result="verified"} 1`,
		`edap_executor_operations_total{operation="scale_deployment",result="verified"} 0`,
		`edap_executor_policy_denied_total 0`,
		`edap_executor_verification_failures_total 0`,
		`edap_executor_verification_seconds_count 1`,
		`edap_executor_mttr_seconds_count 1`,
		`edap_executor_mttr_seconds_sum 30`,
		`edap_executor_rollbacks_total 1`,
		`edap_executor_rollback_rate 0.5`,
	} {
		if !strings.Contains(text, line) {
			t.Errorf("/metrics output is missing %q\n%s", line, text)
		}
	}
}

func TestObserveOperationsDoesNotCountSimulatedInRollbackMetrics(t *testing.T) {
	m := NewMetrics()
	// Simulated operations increment operations_total but never rollback metrics.
	m.ObserveOperations([]string{OperationRollback}, OperationResultSimulated, false)
	m.ObserveOperations([]string{OperationRollback}, OperationResultVerified, false)
	if got := testutil.ToFloat64(m.RollbacksTotal); got != 0 {
		t.Errorf("rollbacks_total after simulated rollbacks = %v, want 0", got)
	}
	if got := testutil.ToFloat64(m.RollbackRate); got != 0 {
		t.Errorf("rollback_rate after simulated rollbacks = %v, want 0", got)
	}
	if got := testutil.ToFloat64(m.OperationsTotal.WithLabelValues(OperationRollback, OperationResultSimulated)); got != 1 {
		t.Errorf("operations_total{rollback,simulated} = %v, want 1", got)
	}
}

func TestRollbackRateFormula(t *testing.T) {
	m := NewMetrics()
	// 1 rollback verified, 1 scale verified, 1 patch verified -> 1/3.
	m.ObserveOperations([]string{OperationRollback}, OperationResultVerified, true)
	m.ObserveOperations([]string{OperationScale}, OperationResultVerified, true)
	if got := testutil.ToFloat64(m.RollbackRate); got != 0.5 {
		t.Errorf("rollback_rate after rollback+scale = %v, want 0.5", got)
	}
	m.ObserveOperations([]string{OperationPatch}, OperationResultVerified, true)
	if got := testutil.ToFloat64(m.RollbackRate); got < 0.333 || got > 0.334 {
		t.Errorf("rollback_rate after 1/3 = %v, want ~0.3333", got)
	}
	// Failed/verification-failed real operations do not enter the denominator
	// (the gauge is the share of *verified* real operations that were rollbacks).
	m.ObserveOperations([]string{OperationPatch}, OperationResultVerificationFailed, true)
	m.ObserveOperations([]string{OperationRollback}, OperationResultFailed, true)
	if got := testutil.ToFloat64(m.RollbackRate); got < 0.333 || got > 0.334 {
		t.Errorf("rollback_rate changed by failed operations: %v", got)
	}
	if got := testutil.ToFloat64(m.RollbacksTotal); got != 1 {
		t.Errorf("rollbacks_total = %v, want 1", got)
	}
}

func TestVerificationAndMTTRMetrics(t *testing.T) {
	m := NewMetrics()
	m.ObserveVerification(5*time.Second, true)
	m.ObserveVerification(1500*time.Millisecond, false)
	if got := testutil.ToFloat64(m.VerificationFailures); got != 1 {
		t.Errorf("verification_failures_total = %v, want 1", got)
	}
	if got := histogramCountFor(t, m, "edap_executor_verification_seconds"); got != 2 {
		t.Errorf("verification_seconds count = %d, want 2", got)
	}
	if got := histogramSumFor(t, m, "edap_executor_verification_seconds"); got < 6.49 || got > 6.51 {
		t.Errorf("verification_seconds sum = %v, want ~6.5", got)
	}

	// Negative durations are clamped to zero (clock skew / message in the future).
	m.ObserveMTTR(-5 * time.Second)
	m.ObserveMTTR(10 * time.Second)
	if got := histogramCountFor(t, m, "edap_executor_mttr_seconds"); got != 2 {
		t.Errorf("mttr_seconds count = %d, want 2", got)
	}
	if got := histogramSumFor(t, m, "edap_executor_mttr_seconds"); got < 9.99 || got > 10.01 {
		t.Errorf("mttr_seconds sum = %v, want 10 (negative clamped to 0)", got)
	}
}

func histogramCountFor(t *testing.T, m *Metrics, name string) uint64 {
	t.Helper()
	return histogramCount(t, m, name)
}

func histogramSumFor(t *testing.T, m *Metrics, name string) float64 {
	t.Helper()
	return histogramSum(t, m, name)
}
