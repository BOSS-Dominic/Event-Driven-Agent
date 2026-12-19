package executor

import (
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Operation label values for edap_executor_operations_total. "text" is used
// for legacy text-only suggestions (operation=""), which the simulated backend
// can represent and the Kubernetes backend refuses.
const (
	OperationScale    = "scale_deployment"
	OperationRollback = "rollback_deployment"
	OperationPatch    = "patch_resources"
	OperationText     = "text"
)

// Result label values for edap_executor_operations_total.
const (
	OperationResultVerified           = "verified"
	OperationResultVerificationFailed = "verification_failed"
	OperationResultFailed             = "failed"
	OperationResultSimulated          = "simulated"
)

// Metrics owns the executor's Prometheus registry. The executor keeps its own
// registry (like the fault-http service) so the shared internal/metrics
// package does not need to know about executor labels.
//
// Exposed series:
//
//	edap_executor_actions_total{state}             state transitions entered
//	edap_executor_actions_current{state}           current rows per state
//	edap_executor_duplicates_total                 duplicate/redelivered action_ids
//	edap_executor_approvals_total{decision,source} approved/rejected decisions
//	edap_executor_executions_total{result}         executed/failed executions
//	edap_executor_dead_letters_total               poison/exhausted records sent to dead_letter
//	edap_executor_retries_total                    ingest retry attempts
//	edap_executor_operations_total{operation,result} structured/simulated operation attempts
//	edap_executor_policy_denied_total              OPA policy denials (no write performed)
//	edap_executor_verification_seconds             post-execution verification duration
//	edap_executor_verification_failures_total      verifications that failed (action -> failed, rollback needed)
//	edap_executor_mttr_seconds                     proxy MTTR: action created_at -> verified execution
//	edap_executor_rollbacks_total                  verified rollback_deployment operations (real backend)
//	edap_executor_rollback_rate                    verified rollbacks / verified real operations (gauge, 0..1)
type Metrics struct {
	Registry *prometheus.Registry

	ActionsTotal    *prometheus.CounterVec
	ActionsCurrent  *prometheus.GaugeVec
	DuplicatesTotal prometheus.Counter
	ApprovalsTotal  *prometheus.CounterVec
	ExecutionsTotal *prometheus.CounterVec
	DeadLetters     prometheus.Counter
	Retries         prometheus.Counter

	OperationsTotal      *prometheus.CounterVec
	PolicyDeniedTotal    prometheus.Counter
	VerificationSeconds  prometheus.Histogram
	VerificationFailures prometheus.Counter
	MTTRSeconds          prometheus.Histogram
	RollbacksTotal       prometheus.Counter
	RollbackRate         prometheus.Gauge

	// mu guards the running totals behind edap_executor_rollback_rate. They
	// count verified real operations/rollbacks, so the gauge is a true ratio of
	// successful real remediations.
	mu                sync.Mutex
	verifiedRealOps   float64
	verifiedRollbacks float64
}

// NewMetrics builds an isolated registry with every executor series
// pre-created at zero so dashboards see the families before the first action.
// Histograms (verification_seconds, mttr_seconds) appear after their first
// observation; that is standard Prometheus histogram behaviour.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	f := promauto.With(reg)

	m := &Metrics{
		Registry: reg,

		ActionsTotal: f.NewCounterVec(prometheus.CounterOpts{
			Name: "edap_executor_actions_total",
			Help: "Action state transitions entered by the executor, by state (proposed, pending_approval, approved, rejected, executed, failed).",
		}, []string{"state"}),
		ActionsCurrent: f.NewGaugeVec(prometheus.GaugeOpts{
			Name: "edap_executor_actions_current",
			Help: "Current number of action rows per state (gauge maintained by the executor process from persisted state).",
		}, []string{"state"}),
		DuplicatesTotal: f.NewCounter(prometheus.CounterOpts{
			Name: "edap_executor_duplicates_total",
			Help: "Redelivered action messages deduplicated by action_id; no state change or second execution occurred.",
		}),
		ApprovalsTotal: f.NewCounterVec(prometheus.CounterOpts{
			Name: "edap_executor_approvals_total",
			Help: "Approval decisions recorded by the executor, by decision (approved, rejected) and source (api, policy, auto).",
		}, []string{"decision", "source"}),
		ExecutionsTotal: f.NewCounterVec(prometheus.CounterOpts{
			Name: "edap_executor_executions_total",
			Help: "Executions attempted by the executor, by result (executed, failed).",
		}, []string{"result"}),
		DeadLetters: f.NewCounter(prometheus.CounterOpts{
			Name: "edap_executor_dead_letters_total",
			Help: "Invalid or unprocessable actions written to the dead_letter topic.",
		}),
		Retries: f.NewCounter(prometheus.CounterOpts{
			Name: "edap_executor_retries_total",
			Help: "Action ingest attempts retried after a transient failure.",
		}),
		OperationsTotal: f.NewCounterVec(prometheus.CounterOpts{
			Name: "edap_executor_operations_total",
			Help: "Remediation operations attempted by the executor, by operation (scale_deployment, rollback_deployment, patch_resources, text) and result (verified, verification_failed, failed, simulated).",
		}, []string{"operation", "result"}),
		PolicyDeniedTotal: f.NewCounter(prometheus.CounterOpts{
			Name: "edap_executor_policy_denied_total",
			Help: "Execution attempts denied by the OPA remediation policy; no Kubernetes write was performed and the action stayed pending_approval.",
		}),
		VerificationSeconds: f.NewHistogram(prometheus.HistogramOpts{
			Name:    "edap_executor_verification_seconds",
			Help:    "Duration of post-execution verification of a Kubernetes operation, in seconds.",
			Buckets: []float64{0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 30, 60, 120},
		}),
		VerificationFailures: f.NewCounter(prometheus.CounterOpts{
			Name: "edap_executor_verification_failures_total",
			Help: "Post-execution verifications that failed; the action is persisted as failed with rollback_needed=true.",
		}),
		MTTRSeconds: f.NewHistogram(prometheus.HistogramOpts{
			Name:    "edap_executor_mttr_seconds",
			Help:    "Proxy MTTR in seconds: action created_at (agent proposal time) to verified Kubernetes execution. Only verified real executions are observed.",
			Buckets: []float64{5, 15, 30, 60, 120, 300, 600, 1200, 1800, 3600, 7200},
		}),
		RollbacksTotal: f.NewCounter(prometheus.CounterOpts{
			Name: "edap_executor_rollbacks_total",
			Help: "Verified rollback_deployment operations performed by the real Kubernetes backend.",
		}),
		RollbackRate: f.NewGauge(prometheus.GaugeOpts{
			Name: "edap_executor_rollback_rate",
			Help: "Share of verified real remediation operations that were rollback_deployment (verified rollbacks / verified real operations); 0 when none.",
		}),
	}

	for _, st := range States {
		m.ActionsTotal.WithLabelValues(string(st))
		m.ActionsCurrent.WithLabelValues(string(st)).Set(0)
	}
	for _, decision := range []string{"approved", "rejected"} {
		for _, source := range []string{ApprovalSourceAPI, ApprovalSourcePolicy, ApprovalSourceAuto} {
			m.ApprovalsTotal.WithLabelValues(decision, source)
		}
	}
	for _, result := range []string{"executed", "failed"} {
		m.ExecutionsTotal.WithLabelValues(result)
	}
	for _, operation := range []string{OperationScale, OperationRollback, OperationPatch, OperationText} {
		for _, result := range []string{
			OperationResultVerified,
			OperationResultVerificationFailed,
			OperationResultFailed,
			OperationResultSimulated,
		} {
			m.OperationsTotal.WithLabelValues(operation, result)
		}
	}

	return m
}

// ObserveOperations records the operations of one execution. operations are
// the structured operations proposed by the action (or a single "text" entry
// for legacy text-only suggestions). result is one of the OperationResult*
// values; real is true only for the Kubernetes backend.
//
// Rollback metrics count verified real rollbacks only: a rollback that failed
// or failed verification is reported through operations_total/verification
// metrics, not as a successful rollback. edap_executor_rollback_rate is
// verified rollbacks divided by verified real operations.
func (m *Metrics) ObserveOperations(operations []string, result string, real bool) {
	if len(operations) == 0 {
		operations = []string{OperationText}
	}
	for _, op := range operations {
		if op == "" {
			op = OperationText
		}
		m.OperationsTotal.WithLabelValues(op, result).Inc()
	}
	if !real || result != OperationResultVerified {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, op := range operations {
		m.verifiedRealOps++
		if op == OperationRollback {
			m.verifiedRollbacks++
			m.RollbacksTotal.Inc()
		}
	}
	if m.verifiedRealOps > 0 {
		m.RollbackRate.Set(m.verifiedRollbacks / m.verifiedRealOps)
	}
}

// ObserveVerification records one verification duration and, when it failed,
// increments the verification-failure counter.
func (m *Metrics) ObserveVerification(d time.Duration, verified bool) {
	if d < 0 {
		d = 0
	}
	m.VerificationSeconds.Observe(d.Seconds())
	if !verified {
		m.VerificationFailures.Inc()
	}
}

// ObserveMTTR records the proxy MTTR (action created_at -> verified execution)
// for a verified real execution. Negative durations are clamped to zero.
func (m *Metrics) ObserveMTTR(d time.Duration) {
	if d < 0 {
		d = 0
	}
	m.MTTRSeconds.Observe(d.Seconds())
}

// Handler serves the registry in Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}
