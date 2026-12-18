// Package metrics owns the Prometheus registry for the Go services. Each
// process builds its own registry so tests can use an isolated one.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics is the shared metric set. The gateway only touches the gateway_*
// metrics and the aggregator only the aggregator_* / consumer_* metrics, but
// sharing one struct keeps the exposition format consistent.
type Metrics struct {
	Registry *prometheus.Registry

	WebhookRequests     *prometheus.CounterVec
	AlertsIgnored       prometheus.Counter
	EventsProduced      *prometheus.CounterVec
	EventsProduceFailed *prometheus.CounterVec

	EventsProcessed   *prometheus.CounterVec
	Retries           prometheus.Counter
	DeadLettered      prometheus.Counter
	IncidentsProduced prometheus.Counter
	ProcessDuration   *prometheus.HistogramVec

	ConsumerLag   *prometheus.GaugeVec
	LagPollErrors prometheus.Counter

	ToolRequests *prometheus.CounterVec
	ToolDuration *prometheus.HistogramVec
}

// New creates a registry with every EDAP metric registered.
func New() *Metrics {
	reg := prometheus.NewRegistry()
	f := promauto.With(reg)

	return &Metrics{
		Registry: reg,

		WebhookRequests: f.NewCounterVec(prometheus.CounterOpts{
			Name: "edap_gateway_webhook_requests_total",
			Help: "Alertmanager webhook requests handled by the gateway, by result.",
		}, []string{"result"}),
		AlertsIgnored: f.NewCounter(prometheus.CounterOpts{
			Name: "edap_gateway_alerts_ignored_total",
			Help: "Alerts ignored by the gateway because they were resolved or malformed.",
		}),
		EventsProduced: f.NewCounterVec(prometheus.CounterOpts{
			Name: "edap_gateway_events_produced_total",
			Help: "Events written to raw_events, by event type.",
		}, []string{"type"}),
		EventsProduceFailed: f.NewCounterVec(prometheus.CounterOpts{
			Name: "edap_gateway_produce_errors_total",
			Help: "Failed writes to raw_events, by event type.",
		}, []string{"type"}),

		EventsProcessed: f.NewCounterVec(prometheus.CounterOpts{
			Name: "edap_aggregator_events_processed_total",
			Help: "raw_events records settled by the aggregator, by outcome (processed, duplicate, suppressed).",
		}, []string{"outcome"}),
		Retries: f.NewCounter(prometheus.CounterOpts{
			Name: "edap_aggregator_retries_total",
			Help: "Processing failures that triggered a retry.",
		}),
		DeadLettered: f.NewCounter(prometheus.CounterOpts{
			Name: "edap_aggregator_dead_letters_total",
			Help: "Records written to the dead_letter topic.",
		}),
		IncidentsProduced: f.NewCounter(prometheus.CounterOpts{
			Name: "edap_aggregator_incidents_produced_total",
			Help: "Incidents written to the incidents topic.",
		}),
		ProcessDuration: f.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "edap_aggregator_process_duration_seconds",
			Help:    "Time spent processing one raw_events record, by outcome (including error attempts).",
			Buckets: prometheus.DefBuckets,
		}, []string{"outcome"}),

		ConsumerLag: f.NewGaugeVec(prometheus.GaugeOpts{
			Name: "edap_consumer_lag",
			Help: "Estimated consumer group lag (high watermark minus committed offset), by topic and partition.",
		}, []string{"group", "topic", "partition"}),
		LagPollErrors: f.NewCounter(prometheus.CounterOpts{
			Name: "edap_aggregator_lag_poll_errors_total",
			Help: "Failed consumer lag polls.",
		}),

		ToolRequests: f.NewCounterVec(prometheus.CounterOpts{
			Name: "edap_tool_requests_total",
			Help: "gRPC tool-service calls, by method and gRPC status code.",
		}, []string{"method", "code"}),
		ToolDuration: f.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "edap_tool_duration_seconds",
			Help:    "Latency of gRPC tool-service calls, by method.",
			Buckets: prometheus.DefBuckets,
		}, []string{"method"}),
	}
}

// Handler serves the registry in Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}
