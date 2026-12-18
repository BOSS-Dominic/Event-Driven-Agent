// Package aggregate implements the core reliability logic of the raw_events
// consumer:
//
//  1. per-event idempotency (an already handled event_id is skipped);
//  2. window suppression per fingerprint (only the first event of a 5 minute
//     window becomes an incident, which is the "aggregation" in the eval);
//  3. bounded retries with exponential backoff;
//  4. dead-lettering of poison records and records whose retries are exhausted.
//
// The package is I/O-agnostic: it depends on small Producer and Store
// interfaces, so the retry / DLQ / dedupe behaviour is unit-testable without
// Kafka or Redis.
package aggregate

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/metrics"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/model"
)

// Outcome labels for edap_aggregator_events_processed_total.
const (
	OutcomeProcessed  = "processed"
	OutcomeDuplicate  = "duplicate"
	OutcomeSuppressed = "suppressed"
)

// Producer is the minimal Kafka producer used by the processor.
type Producer interface {
	Produce(ctx context.Context, topic, key string, value []byte) error
}

// Store is the idempotency and aggregation-window state.
type Store interface {
	IsProcessed(ctx context.Context, eventID string) (bool, error)
	MarkProcessed(ctx context.Context, eventID string, ttl time.Duration) error
	IsWindowSeen(ctx context.Context, fingerprint string, windowStart time.Time) (bool, error)
	MarkWindowSeen(ctx context.Context, fingerprint string, windowStart time.Time, ttl time.Duration) error
}

// RecordMeta identifies the source record in logs and the dead-letter envelope.
type RecordMeta struct {
	Topic     string
	Partition int
	Offset    int64
	GroupID   string
}

// Config controls the processor. Zero values except BaseBackoff get sane
// defaults in NewProcessor.
type Config struct {
	IncidentsTopic string
	DLQTopic       string
	Window         time.Duration // 0 disables aggregation (one incident per event)
	IdempotencyTTL time.Duration
	MaxAttempts    int
	BaseBackoff    time.Duration
	// WindowGrace keeps the window key alive after the window ends so a late
	// event for the same window is still suppressed.
	WindowGrace time.Duration
}

// Processor consumes records one at a time. One instance runs per partition
// assignment; kafka-go only hands a partition to one consumer in a group, so
// the check-then-set logic in Redis does not race.
type Processor struct {
	cfg      Config
	store    Store
	producer Producer
	metrics  *metrics.Metrics
	logger   *slog.Logger

	now   func() time.Time
	sleep func(ctx context.Context, d time.Duration) error
}

// NewProcessor validates cfg and builds a processor.
func NewProcessor(cfg Config, store Store, producer Producer, m *metrics.Metrics, logger *slog.Logger) *Processor {
	if cfg.MaxAttempts < 1 {
		cfg.MaxAttempts = 1
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 200 * time.Millisecond
	}
	if cfg.IdempotencyTTL <= 0 {
		cfg.IdempotencyTTL = 24 * time.Hour
	}
	if cfg.WindowGrace <= 0 {
		cfg.WindowGrace = 10 * time.Minute
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Processor{
		cfg:      cfg,
		store:    store,
		producer: producer,
		metrics:  m,
		logger:   logger,
		now:      time.Now,
		sleep:    sleepWithContext,
	}
}

// Handle processes one raw_events record. It returns nil when the record may be
// committed:
//
//   - processed: incident produced, idempotency/window state written;
//   - duplicate: event_id already processed, nothing to do;
//   - suppressed: a later event in an already-emitted window;
//   - dead-lettered: poison record, or retries exhausted and the DLQ write
//     succeeded.
//
// It returns an error only when the record must NOT be committed: the context
// was cancelled, or publishing to dead_letter failed (the consumer must retry
// rather than drop the record).
func (p *Processor) Handle(ctx context.Context, raw []byte, meta RecordMeta) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	ev, err := model.ParseEvent(raw)
	if err != nil {
		p.logger.Warn("invalid event, dead-lettering",
			"topic", meta.Topic, "partition", meta.Partition, "offset", meta.Offset, "error", err)
		return p.deadLetter(ctx, raw, "", meta, 0, err)
	}

	var lastErr error
	for attempt := 1; attempt <= p.cfg.MaxAttempts; attempt++ {
		if attempt > 1 {
			backoff := p.cfg.BaseBackoff * time.Duration(1<<(attempt-2))
			if err := p.sleep(ctx, backoff); err != nil {
				return err
			}
			// Count the retry only after the backoff completed; a cancellation
			// during the wait never reaches a new attempt.
			p.metrics.Retries.Inc()
		}

		started := p.now()
		outcome, procErr := p.process(ctx, ev)
		duration := p.now().Sub(started).Seconds()
		if procErr == nil {
			p.metrics.EventsProcessed.WithLabelValues(outcome).Inc()
			p.metrics.ProcessDuration.WithLabelValues(outcome).Observe(duration)
			return nil
		}

		p.metrics.ProcessDuration.WithLabelValues("error").Observe(duration)
		lastErr = procErr
		p.logger.Warn("event processing failed",
			"event_id", ev.EventID, "fingerprint", ev.Fingerprint,
			"attempt", attempt, "max_attempts", p.cfg.MaxAttempts, "error", procErr)
	}

	p.logger.Error("retries exhausted, dead-lettering",
		"event_id", ev.EventID, "attempts", p.cfg.MaxAttempts, "error", lastErr)
	return p.deadLetter(ctx, raw, ev.Fingerprint, meta, p.cfg.MaxAttempts, lastErr)
}

// process runs the idempotency check, window check and incident emission for
// one event. Any error is retryable; state is written only after the incident
// has been produced.
func (p *Processor) process(ctx context.Context, ev model.Event) (string, error) {
	processed, err := p.store.IsProcessed(ctx, ev.EventID)
	if err != nil {
		return "", fmt.Errorf("check idempotency: %w", err)
	}
	if processed {
		return OutcomeDuplicate, nil
	}

	if p.cfg.Window > 0 {
		windowStart := model.WindowStart(ev.OccurredAt, p.cfg.Window)
		seen, err := p.store.IsWindowSeen(ctx, ev.Fingerprint, windowStart)
		if err != nil {
			return "", fmt.Errorf("check aggregation window: %w", err)
		}

		if seen {
			// A later event for a window that was already emitted: drop it,
			// but remember the event_id so a redelivery is a cheap no-op.
			if err := p.store.MarkProcessed(ctx, ev.EventID, p.cfg.IdempotencyTTL); err != nil {
				return "", fmt.Errorf("mark processed (suppressed): %w", err)
			}
			return OutcomeSuppressed, nil
		}

		incident := model.NewIncident(ev, p.cfg.Window, p.now())
		if err := p.emitIncident(ctx, incident); err != nil {
			return "", err
		}
		windowTTL := p.cfg.Window + p.cfg.WindowGrace
		if err := p.store.MarkWindowSeen(ctx, ev.Fingerprint, windowStart, windowTTL); err != nil {
			return "", fmt.Errorf("mark aggregation window: %w", err)
		}
		if err := p.store.MarkProcessed(ctx, ev.EventID, p.cfg.IdempotencyTTL); err != nil {
			return "", fmt.Errorf("mark processed: %w", err)
		}
		return OutcomeProcessed, nil
	}

	// Aggregation disabled: every event becomes its own incident.
	incident := model.NewIncident(ev, 0, p.now())
	if err := p.emitIncident(ctx, incident); err != nil {
		return "", err
	}
	if err := p.store.MarkProcessed(ctx, ev.EventID, p.cfg.IdempotencyTTL); err != nil {
		return "", fmt.Errorf("mark processed: %w", err)
	}
	return OutcomeProcessed, nil
}

func (p *Processor) emitIncident(ctx context.Context, incident model.Incident) error {
	payload, err := json.Marshal(incident)
	if err != nil {
		return fmt.Errorf("marshal incident: %w", err)
	}
	if err := p.producer.Produce(ctx, p.cfg.IncidentsTopic, incident.Fingerprint, payload); err != nil {
		return fmt.Errorf("produce incident: %w", err)
	}
	p.metrics.IncidentsProduced.Inc()
	p.logger.Info("incident produced",
		"incident_id", incident.IncidentID, "fingerprint", incident.Fingerprint,
		"type", incident.Type, "window_start", incident.WindowStart)
	return nil
}

// deadLetter publishes the failed record. Returning nil means the DLQ write
// succeeded and the source offset can be committed. A DLQ write failure is
// returned so the consumer retries and never drops the record.
func (p *Processor) deadLetter(ctx context.Context, raw []byte, key string, meta RecordMeta, attempts int, cause error) error {
	dl := model.NewDeadLetter(raw, key, meta.Topic, meta.GroupID, meta.Partition, meta.Offset, attempts, cause, p.now())
	payload, err := json.Marshal(dl)
	if err != nil {
		return fmt.Errorf("marshal dead letter: %w", err)
	}
	if err := p.producer.Produce(ctx, p.cfg.DLQTopic, key, payload); err != nil {
		return fmt.Errorf("produce dead letter: %w", err)
	}
	p.metrics.DeadLettered.Inc()
	errText := ""
	if cause != nil {
		errText = cause.Error()
	}
	p.logger.Error("record moved to dead_letter",
		"topic", meta.Topic, "partition", meta.Partition, "offset", meta.Offset,
		"attempts", attempts, "error", errText)
	return nil
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
