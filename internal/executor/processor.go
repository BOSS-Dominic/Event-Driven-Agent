package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/model"
)

// Producer is the minimal Kafka producer the processor needs for
// dead-lettering (satisfied by *broker.Producer).
type Producer interface {
	Produce(ctx context.Context, topic, key string, value []byte) error
}

// ActionIngestor is the part of *Service the Kafka processor needs.
type ActionIngestor interface {
	Ingest(ctx context.Context, msg ActionMessage, raw []byte, meta RecordMeta) (IngestResult, error)
}

// ProcessorConfig controls retries and dead-lettering. Zero values get safe
// defaults in NewProcessor.
type ProcessorConfig struct {
	// DLQTopic receives invalid records and records whose ingest retries are
	// exhausted. It defaults to the shared dead_letter topic and the envelope
	// is model.DeadLetter, the same contract the aggregator writes; consumers
	// can tell them apart by source_topic/consumer_group.
	DLQTopic string
	// MaxAttempts bounds the ingest attempts per record. Transient failures
	// (for example a Postgres blip) are retried with exponential backoff. A
	// poison record is dead-lettered immediately with attempts=0.
	MaxAttempts int
	// BaseBackoff is the delay before the second attempt; each further attempt
	// doubles it. (Backoff is skipped on the final attempt: there is no wait
	// between the last failed attempt and dead-lettering.)
	BaseBackoff time.Duration
}

// Processor settles one `actions` record at a time.
//
// Failure semantics (mirrors the aggregator):
//   - poison record (invalid JSON/contract) -> dead-letter immediately, commit
//     only after the DLQ produce succeeds;
//   - transient ingest error -> retried up to MaxAttempts with exponential
//     backoff; if still failing, dead-letter with attempts=MaxAttempts and
//     commit only after that DLQ produce succeeds;
//   - DLQ produce fails -> Handle returns an error; the consumer does not
//     commit and retries the same record, so nothing is dropped;
//   - a duplicate action_id is not an error: Service.Ingest records it and
//     returns nil, so the offset is committed after that durable write.
type Processor struct {
	cfg     ProcessorConfig
	svc     ActionIngestor
	dlq     Producer
	metrics *Metrics
	logger  *slog.Logger
	now     func() time.Time
	sleep   func(ctx context.Context, d time.Duration) error
}

// NewProcessor builds a processor. A nil Metrics gets a fresh registry and a
// nil logger becomes slog.Default().
func NewProcessor(cfg ProcessorConfig, svc ActionIngestor, dlq Producer, m *Metrics, logger *slog.Logger) *Processor {
	if cfg.DLQTopic == "" {
		cfg.DLQTopic = "dead_letter"
	}
	if cfg.MaxAttempts < 1 {
		cfg.MaxAttempts = 1
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 200 * time.Millisecond
	}
	if m == nil {
		m = NewMetrics()
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Processor{
		cfg:     cfg,
		svc:     svc,
		dlq:     dlq,
		metrics: m,
		logger:  logger,
		now:     time.Now,
		sleep:   sleepWithContext,
	}
}

// Handle processes one raw `actions` record. It returns nil when the record
// may be committed: the action is durably persisted (new or duplicate), or the
// record was safely dead-lettered. It returns an error only when the record
// must NOT be committed (context cancelled, or the DLQ publish failed).
func (p *Processor) Handle(ctx context.Context, raw []byte, meta RecordMeta) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	msg, err := ParseActionMessage(raw)
	if err != nil {
		p.logger.Warn("invalid action message, dead-lettering",
			"topic", meta.Topic, "partition", meta.Partition, "offset", meta.Offset, "error", err)
		return p.deadLetter(ctx, raw, "", meta, 0, err)
	}

	key := msg.IncidentID
	if key == "" {
		key = msg.ActionID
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

		_, ingestErr := p.svc.Ingest(ctx, msg, raw, meta)
		if ingestErr == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}

		lastErr = ingestErr
		p.logger.Warn("action ingest failed",
			"action_id", msg.ActionID, "incident_id", msg.IncidentID,
			"attempt", attempt, "max_attempts", p.cfg.MaxAttempts, "error", ingestErr)
	}

	p.logger.Error("action ingest retries exhausted, dead-lettering",
		"action_id", msg.ActionID, "incident_id", msg.IncidentID,
		"attempts", p.cfg.MaxAttempts, "error", lastErr)
	return p.deadLetter(ctx, raw, key, meta, p.cfg.MaxAttempts, lastErr)
}

// deadLetter publishes the failed record to the dead-letter topic. Returning
// nil means the DLQ write succeeded and the source offset may be committed; a
// DLQ write failure is returned so the consumer retries and never drops the
// record.
func (p *Processor) deadLetter(ctx context.Context, raw []byte, key string, meta RecordMeta, attempts int, cause error) error {
	if p.dlq == nil {
		return fmt.Errorf("dead-letter record from %s[%d]@%d: no dead-letter producer configured",
			meta.Topic, meta.Partition, meta.Offset)
	}
	dl := model.NewDeadLetter(raw, key, meta.Topic, meta.GroupID, meta.Partition, meta.Offset, attempts, cause, p.now())
	payload, err := json.Marshal(dl)
	if err != nil {
		return fmt.Errorf("marshal dead letter: %w", err)
	}
	if err := p.dlq.Produce(ctx, p.cfg.DLQTopic, key, payload); err != nil {
		return fmt.Errorf("produce dead letter to %s: %w", p.cfg.DLQTopic, err)
	}
	p.metrics.DeadLetters.Inc()
	errText := ""
	if cause != nil {
		errText = cause.Error()
	}
	p.logger.Error("record moved to dead_letter",
		"topic", meta.Topic, "partition", meta.Partition, "offset", meta.Offset,
		"dead_letter_topic", p.cfg.DLQTopic, "attempts", attempts, "error", errText)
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
