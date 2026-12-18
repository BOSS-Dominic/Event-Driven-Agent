package executor

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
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
//	edap_executor_executions_total{result}         executed/failed simulations
//	edap_executor_dead_letters_total               poison/exhausted records sent to dead_letter
//	edap_executor_retries_total                    ingest retry attempts
type Metrics struct {
	Registry *prometheus.Registry

	ActionsTotal    *prometheus.CounterVec
	ActionsCurrent  *prometheus.GaugeVec
	DuplicatesTotal prometheus.Counter
	ApprovalsTotal  *prometheus.CounterVec
	ExecutionsTotal *prometheus.CounterVec
	DeadLetters     prometheus.Counter
	Retries         prometheus.Counter
}

// NewMetrics builds an isolated registry with every executor series
// pre-created at zero so dashboards see the families before the first action.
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
			Help: "Simulated executions attempted by the executor, by result (executed, failed).",
		}, []string{"result"}),
		DeadLetters: f.NewCounter(prometheus.CounterOpts{
			Name: "edap_executor_dead_letters_total",
			Help: "Invalid or unprocessable actions written to the dead_letter topic.",
		}),
		Retries: f.NewCounter(prometheus.CounterOpts{
			Name: "edap_executor_retries_total",
			Help: "Action ingest attempts retried after a transient failure.",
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

	return m
}

// Handler serves the registry in Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}
