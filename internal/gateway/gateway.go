// Package gateway exposes the Alertmanager webhook and writes normalized
// events to Kafka. It is deliberately thin: reliability (idempotency, retries,
// aggregation, DLQ) lives in the aggregator.
package gateway

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/metrics"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/model"
)

// Producer is the minimal Kafka producer the handler needs.
type Producer interface {
	Produce(ctx context.Context, topic, key string, value []byte) error
}

// Config controls the webhook handler.
type Config struct {
	RawTopic     string
	MaxBodyBytes int64
}

// Handler serves POST /webhook.
type Handler struct {
	cfg      Config
	producer Producer
	logger   *slog.Logger
	metrics  *metrics.Metrics
}

// NewHandler builds the webhook handler.
func NewHandler(cfg Config, producer Producer, logger *slog.Logger, m *metrics.Metrics) *Handler {
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = 1 << 20 // 1 MiB
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Handler{cfg: cfg, producer: producer, logger: logger, metrics: m}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, h.cfg.MaxBodyBytes+1))
	if err != nil {
		h.metrics.WebhookRequests.WithLabelValues("bad_request").Inc()
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "failed to read request body"})
		return
	}
	if int64(len(body)) > h.cfg.MaxBodyBytes {
		h.metrics.WebhookRequests.WithLabelValues("bad_request").Inc()
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"error": "request body too large"})
		return
	}

	parsed, err := model.ParseAlertmanager(body)
	if err != nil {
		h.metrics.WebhookRequests.WithLabelValues("bad_request").Inc()
		h.logger.Warn("invalid alertmanager payload", "error", err)
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid payload"})
		return
	}
	// Count ignored alerts before producing events so the metric is still
	// accurate when a produce fails part-way through the notification.
	if parsed.Ignored > 0 {
		h.metrics.AlertsIgnored.Add(float64(parsed.Ignored))
	}

	accepted := 0
	for _, ev := range parsed.Events {
		if err := ev.Validate(); err != nil {
			// Defensive: the normalizer should always produce a valid event.
			// A 500 is retryable, so a bug is not silently swallowed.
			h.metrics.WebhookRequests.WithLabelValues("internal_error").Inc()
			h.logger.Error("normalized event failed validation",
				"event_id", ev.EventID, "error", err)
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "invalid normalized event", "accepted": accepted})
			return
		}
		payload, err := json.Marshal(ev)
		if err != nil {
			h.metrics.EventsProduceFailed.WithLabelValues(ev.Type).Inc()
			h.metrics.WebhookRequests.WithLabelValues("produce_error").Inc()
			h.logger.Error("marshal event failed", "event_id", ev.EventID, "error", err)
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "failed to encode event", "accepted": accepted})
			return
		}
		if err := h.producer.Produce(r.Context(), h.cfg.RawTopic, ev.Fingerprint, payload); err != nil {
			// A 503 makes Alertmanager redeliver the notification. Event IDs
			// are deterministic, so already-produced events are deduplicated
			// by the aggregator and the retry is safe.
			h.metrics.EventsProduceFailed.WithLabelValues(ev.Type).Inc()
			h.metrics.WebhookRequests.WithLabelValues("produce_error").Inc()
			h.logger.Error("produce raw event failed",
				"event_id", ev.EventID, "type", ev.Type, "error", err)
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "failed to publish event", "accepted": accepted})
			return
		}
		h.metrics.EventsProduced.WithLabelValues(ev.Type).Inc()
		h.logger.Info("raw event accepted",
			"event_id", ev.EventID, "type", ev.Type, "fingerprint", ev.Fingerprint)
		accepted++
	}

	h.metrics.WebhookRequests.WithLabelValues("accepted").Inc()
	writeJSON(w, http.StatusAccepted, map[string]any{
		"accepted": accepted,
		"ignored":  parsed.Ignored,
	})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
