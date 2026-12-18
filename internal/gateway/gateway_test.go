package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/metrics"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/model"
)

const webhookPayload = `{
  "version": "4",
  "groupKey": "{}:{alertname=\"KubePodPendingFault\"}",
  "status": "firing",
  "receiver": "webhook",
  "externalURL": "http://alertmanager:9093",
  "alerts": [
    {
      "status": "firing",
      "labels": {
        "alertname": "KubePodPendingFault",
        "namespace": "faults",
        "pod": "pending-cpu-abc",
        "severity": "warning"
      },
      "annotations": {"summary": "Pod is Pending"},
      "startsAt": "2026-12-19T10:00:00Z",
      "fingerprint": "abc123"
    },
    {
      "status": "firing",
      "labels": {
        "alertname": "KubePodCrashLoopFault",
        "namespace": "faults",
        "pod": "crashloop-xyz",
        "severity": "warning"
      },
      "annotations": {"summary": "Pod is CrashLoopBackOff"},
      "startsAt": "2026-12-19T10:00:05Z",
      "fingerprint": "def456"
    },
    {
      "status": "resolved",
      "labels": {"alertname": "KubePodPendingFault"},
      "startsAt": "2026-12-19T09:00:00Z",
      "endsAt": "2026-12-19T09:30:00Z"
    }
  ]
}`

type published struct {
	topic string
	key   string
	value []byte
}

type fakeProducer struct {
	mu         sync.Mutex
	messages   []published
	fail       bool
	calls      int
	failOnCall int // 1-based Produce call that fails; 0 never fails this way
}

func (p *fakeProducer) Produce(_ context.Context, topic, key string, value []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	if p.fail || (p.failOnCall > 0 && p.calls == p.failOnCall) {
		return errors.New("kafka down")
	}
	p.messages = append(p.messages, published{topic: topic, key: key, value: append([]byte(nil), value...)})
	return nil
}

func (p *fakeProducer) all() []published {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]published(nil), p.messages...)
}

func newTestHandler(producer Producer, maxBody int64) (*Handler, *metrics.Metrics) {
	m := metrics.New()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	h := NewHandler(Config{
		RawTopic:     "raw_events",
		MaxBodyBytes: maxBody,
	}, producer, logger, m)
	return h, m
}

func TestWebhookAcceptsFiringAlerts(t *testing.T) {
	producer := &fakeProducer{}
	h, m := newTestHandler(producer, 0)

	req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(webhookPayload))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202, body=%s", rec.Code, rec.Body.String())
	}
	var body struct {
		Accepted int `json:"accepted"`
		Ignored  int `json:"ignored"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Accepted != 2 || body.Ignored != 1 {
		t.Errorf("response = %+v, want accepted=2 ignored=1", body)
	}

	msgs := producer.all()
	if len(msgs) != 2 {
		t.Fatalf("produced %d messages, want 2", len(msgs))
	}
	for i, msg := range msgs {
		if msg.topic != "raw_events" {
			t.Errorf("message %d topic = %q, want raw_events", i, msg.topic)
		}
		var ev model.Event
		if err := json.Unmarshal(msg.value, &ev); err != nil {
			t.Fatalf("message %d is not a valid event: %v", i, err)
		}
		if err := ev.Validate(); err != nil {
			t.Errorf("message %d event invalid: %v", i, err)
		}
		if msg.key != ev.Fingerprint {
			t.Errorf("message %d key = %q, want fingerprint %q", i, msg.key, ev.Fingerprint)
		}
	}
	if first := msgs[0]; first.topic == "" || len(first.value) == 0 {
		t.Error("empty message")
	}

	if got := testutil.ToFloat64(m.WebhookRequests.WithLabelValues("accepted")); got != 1 {
		t.Errorf("webhook accepted counter = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.EventsProduced.WithLabelValues("pod_pending")); got != 1 {
		t.Errorf("events produced (pod_pending) = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.AlertsIgnored); got != 1 {
		t.Errorf("alerts ignored = %v, want 1", got)
	}
}

func TestWebhookRetryProducesSameEventIDs(t *testing.T) {
	producer := &fakeProducer{}
	h, _ := newTestHandler(producer, 0)

	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(webhookPayload))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("attempt %d: status = %d", i, rec.Code)
		}
	}

	msgs := producer.all()
	if len(msgs) != 4 {
		t.Fatalf("produced %d messages, want 4 (2 alerts x 2 deliveries)", len(msgs))
	}
	ids := map[string]int{}
	for _, msg := range msgs {
		var ev model.Event
		if err := json.Unmarshal(msg.value, &ev); err != nil {
			t.Fatalf("decode event: %v", err)
		}
		ids[ev.EventID]++
	}
	if len(ids) != 2 {
		t.Fatalf("got %d distinct event IDs across two deliveries, want 2 (deterministic IDs)", len(ids))
	}
	for id, count := range ids {
		if count != 2 {
			t.Errorf("event %s produced %d times, want 2", id, count)
		}
	}
}

func TestWebhookMethodNotAllowed(t *testing.T) {
	h, _ := newTestHandler(&fakeProducer{}, 0)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/webhook", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", rec.Code)
	}
}

func TestWebhookInvalidPayload(t *testing.T) {
	producer := &fakeProducer{}
	h, m := newTestHandler(producer, 0)

	for _, body := range []string{"", "{broken", `{"alerts":"nope"}`} {
		req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(body))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("body %q: status = %d, want 400", body, rec.Code)
		}
	}
	if got := len(producer.all()); got != 0 {
		t.Errorf("invalid payload produced %d messages", got)
	}
	if got := testutil.ToFloat64(m.WebhookRequests.WithLabelValues("bad_request")); got != 3 {
		t.Errorf("bad_request counter = %v, want 3", got)
	}
}

func TestWebhookBodyTooLarge(t *testing.T) {
	h, _ := newTestHandler(&fakeProducer{}, 16)
	req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(webhookPayload))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", rec.Code)
	}
}

func TestWebhookProduceFailureReturns503(t *testing.T) {
	producer := &fakeProducer{fail: true}
	h, m := newTestHandler(producer, 0)

	req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(webhookPayload))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503 so Alertmanager retries", rec.Code)
	}
	if got := testutil.ToFloat64(m.WebhookRequests.WithLabelValues("produce_error")); got != 1 {
		t.Errorf("produce_error counter = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.EventsProduceFailed.WithLabelValues("pod_pending")); got != 1 {
		t.Errorf("produce failure counter = %v, want 1", got)
	}
}

func TestWebhookPartialProduceFailureIsRetrySafe(t *testing.T) {
	producer := &fakeProducer{failOnCall: 2} // first alert is produced, second fails
	h, m := newTestHandler(producer, 0)

	req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(webhookPayload))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503 on partial produce failure", rec.Code)
	}
	if got := len(producer.all()); got != 1 {
		t.Fatalf("produced %d messages, want 1 before the failure", got)
	}
	if got := testutil.ToFloat64(m.AlertsIgnored); got != 1 {
		t.Errorf("alerts ignored after partial failure = %v, want 1 (the resolved alert was still counted)", got)
	}

	// Alertmanager retries the whole notification. The first alert is produced
	// again with the same event_id, which the aggregator deduplicates.
	producer.failOnCall = 0
	req = httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(webhookPayload))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("retry status = %d, want 202", rec.Code)
	}
	msgs := producer.all()
	if len(msgs) != 3 {
		t.Fatalf("produced %d messages after retry, want 3", len(msgs))
	}
	ids := make([]string, 0, len(msgs))
	for _, msg := range msgs {
		var ev model.Event
		if err := json.Unmarshal(msg.value, &ev); err != nil {
			t.Fatalf("decode event: %v", err)
		}
		ids = append(ids, ev.EventID)
	}
	// Messages, in order: alert 1 (first delivery), alert 1 (retry), alert 2.
	if ids[0] != ids[1] {
		t.Errorf("retried alert got a new event_id: %q vs %q", ids[0], ids[1])
	}
	if ids[1] == ids[2] {
		t.Errorf("second alert must have its own event_id, got %q", ids[2])
	}
}

func TestWebhookNoFiringAlertsAccepted(t *testing.T) {
	producer := &fakeProducer{}
	h, _ := newTestHandler(producer, 0)
	payload := `{"alerts":[{"status":"resolved","labels":{"alertname":"KubePodPendingFault"},"startsAt":"2026-12-19T09:00:00Z"}]}`
	req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(payload))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202 (resolved alerts must not make Alertmanager retry)", rec.Code)
	}
	if got := len(producer.all()); got != 0 {
		t.Errorf("produced %d messages, want 0", got)
	}
}
