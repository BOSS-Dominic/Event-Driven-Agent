// Package replay implements safe, auditable re-injection of dead_letter
// records back into the raw_events pipeline.
//
// A dead_letter record is the original raw_events payload wrapped by the
// aggregator (or executor) in a model.DeadLetter envelope. Replaying the
// payload unchanged would usually be a no-op: the original event_id is (or may
// be) already marked as processed in Redis, and the original occurred_at points
// at an aggregation window that may already have emitted an incident. The
// replayer therefore always gives the replayed event:
//
//   - a NEW event_id (default "replay-<uuid>"), so the per-event idempotency
//     marker cannot silently suppress the replay;
//   - a NEW occurred_at (replay time by default, or Options.OccurredAt), so the
//     event lands in the current/new aggregation window instead of the old one;
//   - its original identity and DLQ coordinates under payload._replay, so the
//     replay can be traced back to the dead letter it came from.
//
// Fingerprint, source, type, severity, trace_id and payload are preserved for
// valid events, so replaying the same dead letter repeatedly still hits the
// per-fingerprint window suppression inside the same window. That is the
// intended safety property: a replay creates at most one incident per
// fingerprint per window; a new incident requires a new window (or a different
// fingerprint).
//
// Payloads that are not valid events (poison records) are repaired into the
// minimal valid Event contract when Options.Repair is true, or skipped when it
// is false. Invalid JSON (or a JSON value that is not an event object) becomes
// a synthetic "Replay" event whose payload keeps the original bytes under
// payload._replay.original_raw.
//
// The package is I/O-agnostic: it depends on small Fetcher and Producer
// interfaces, so the replay decision and the counting/reporting loop are
// unit-testable without Kafka or Redis.
package replay

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/model"
)

// Replay outcomes reported per record and counted in Summary.
const (
	KindValid     = "valid"     // original payload was already a valid event
	KindRepaired  = "repaired"  // original payload was repaired into a valid event
	KindSynthetic = "synthetic" // original payload was not JSON / not an event object
	KindSkipped   = "skipped"   // unreplayable because -repair is disabled
)

// Defaults used when a poison payload has to be repaired or synthesised.
const (
	DefaultSource   = "dlq-replay"
	DefaultType     = "Replay"
	DefaultSeverity = "warning"
)

// ReplayField is the payload key under which replay provenance is written.
const ReplayField = "_replay"

// Record is one dead_letter record read from Kafka.
type Record struct {
	Topic     string
	Partition int
	Offset    int64
	Key       string
	Value     []byte
}

// Fetcher streams dead_letter records. Next returns io.EOF when the source
// snapshot is drained; any other error aborts the replay.
type Fetcher interface {
	Next(ctx context.Context) (Record, error)
}

// Producer publishes one replayed raw_events record. *broker.Producer
// implements it.
type Producer interface {
	Produce(ctx context.Context, topic, key string, value []byte) error
}

// Options controls a replay run.
type Options struct {
	// DLQTopic is only used for reporting and logging; the Fetcher already
	// knows which topic it reads.
	DLQTopic string
	// RawTopic is the topic replayed events are published to. Default raw_events.
	RawTopic string
	// DryRun reads, builds and reports but publishes nothing.
	DryRun bool
	// Repair turns invalid payloads into valid events instead of skipping them.
	// The zero value is false (strict); the CLI defaults to true.
	Repair bool
	// Limit is the maximum number of dead_letter records to read (0 = all
	// records present when the run starts). It counts read records, including
	// skipped ones, not just replayed ones.
	Limit int
	// OccurredAt, when non-zero, is used as occurred_at for every replayed
	// event. When zero, the replay run uses Now() once, so all records replayed
	// by one invocation share the same occurred_at / aggregation window.
	OccurredAt time.Time
	// Now defaults to time.Now.
	Now func() time.Time
	// NewID returns the new event_id for a replayed event. It is called once
	// per record; defaults to "replay-<uuid>".
	NewID func() string
	// Logger defaults to slog.Default().
	Logger *slog.Logger
}

func (o Options) withDefaults() Options {
	if o.RawTopic == "" {
		o.RawTopic = "raw_events"
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.NewID == nil {
		o.NewID = func() string { return "replay-" + uuid.NewString() }
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	return o
}

// Summary is the machine-readable result of one replay run. It is printed as
// a single JSON object on stdout by the CLI.
type Summary struct {
	DLQTopic         string    `json:"dlq_topic"`
	RawTopic         string    `json:"raw_topic"`
	Mode             string    `json:"mode"` // "dry-run" or "requeue"
	Repair           bool      `json:"repair"`
	Limit            int       `json:"limit"`
	Available        int       `json:"available"` // records present in the DLQ snapshot, when known
	OccurredAt       string    `json:"occurred_at"`
	OccurredAtPinned bool      `json:"occurred_at_pinned"`
	StartedAt        time.Time `json:"started_at"`
	FinishedAt       time.Time `json:"finished_at"`
	ElapsedMS        int64     `json:"elapsed_ms"`
	Read             int       `json:"read"`
	Valid            int       `json:"valid"`
	Repaired         int       `json:"repaired"`
	Synthetic        int       `json:"synthetic"`
	EnvelopeFallback int       `json:"envelope_fallback"`
	Planned          int       `json:"planned"`
	Produced         int       `json:"produced"`
	Skipped          int       `json:"skipped"`
	Failed           int       `json:"failed"`
	LimitReached     bool      `json:"limit_reached"`
}

// Plan is the replay decision for one dead_letter record.
type Plan struct {
	Kind             string      `json:"kind"`
	Event            model.Event `json:"event"`
	Payload          []byte      `json:"-"`
	NewEventID       string      `json:"new_event_id,omitempty"`
	OriginalEventID  string      `json:"original_event_id,omitempty"`
	Repairs          []string    `json:"repairs,omitempty"`
	SkipReason       string      `json:"skip_reason,omitempty"`
	EnvelopeFallback bool        `json:"envelope_fallback,omitempty"`
}

// Build turns one dead_letter record into the raw_events event to replay. It
// never mutates rec. When Repair is false an invalid payload yields
// Kind=skipped. The only error is a failure to marshal the replayed event.
func Build(rec Record, opts Options) (Plan, error) {
	opts = opts.withDefaults()

	newID := opts.NewID()
	replayAt := opts.OccurredAt
	if replayAt.IsZero() {
		replayAt = opts.Now()
	}
	replayAt = replayAt.UTC()

	env, payload, fallback := decodeEnvelope(rec.Value)

	meta := map[string]any{
		"replay_id":         newID,
		"replayed_at":       replayAt.Format(time.RFC3339Nano),
		"dlq_topic":         rec.Topic,
		"dlq_partition":     rec.Partition,
		"dlq_offset":        rec.Offset,
		"attempts":          env.Attempts,
		"envelope_fallback": fallback,
	}
	if rec.Key != "" {
		meta["dlq_key"] = rec.Key
	}
	if env.SourceTopic != "" {
		meta["source_topic"] = env.SourceTopic
		meta["source_partition"] = env.Partition
		meta["source_offset"] = env.Offset
		meta["source_group"] = env.ConsumerGroup
	}
	if !env.FailedAt.IsZero() {
		meta["failed_at"] = env.FailedAt.UTC().Format(time.RFC3339Nano)
	}
	if env.Error != "" {
		meta["error"] = env.Error
	}

	plan, err := buildEvent(payload, meta, replayAt, newID, opts.Repair)
	if err != nil {
		return Plan{}, err
	}
	plan.EnvelopeFallback = fallback
	return plan, nil
}

// buildEvent decodes payload as an Event, repairs it if needed, or synthesises
// one. meta is embedded into the replayed event as payload._replay.
func buildEvent(payload []byte, meta map[string]any, replayAt time.Time, newID string, repair bool) (Plan, error) {
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) > 0 && trimmed[0] == '{' {
		var ev model.Event
		if err := json.Unmarshal(trimmed, &ev); err == nil {
			origEventID := ev.EventID
			setOriginal(meta, origEventID, ev.OccurredAt)

			repairs := repairEvent(&ev, payload)
			if len(repairs) > 0 && !repair {
				return Plan{
					Kind:            KindSkipped,
					NewEventID:      newID,
					OriginalEventID: origEventID,
					Repairs:         repairs,
					SkipReason:      "payload needs repair (" + strings.Join(repairs, ", ") + ") and repair is disabled",
				}, nil
			}
			if len(repairs) > 0 {
				meta["repairs"] = repairs
				meta["original_payload"] = json.RawMessage(append([]byte(nil), payload...))
			}

			ev.EventID = newID
			ev.OccurredAt = replayAt
			if ev.Payload == nil {
				ev.Payload = map[string]any{}
			}
			ev.Payload[ReplayField] = meta
			if err := ev.Validate(); err != nil {
				// Never emit an invalid event: repairEvent is supposed to make
				// the event valid, so this is only reachable if the repair
				// logic and Event.Validate drift apart.
				return Plan{}, fmt.Errorf("repaired event still invalid: %w", err)
			}

			kind := KindValid
			if len(repairs) > 0 {
				kind = KindRepaired
			}
			plan := Plan{
				Kind:            kind,
				Event:           ev,
				NewEventID:      newID,
				OriginalEventID: origEventID,
				Repairs:         repairs,
			}
			plan.Payload, err = json.Marshal(ev)
			if err != nil {
				return Plan{}, fmt.Errorf("marshal replayed event: %w", err)
			}
			return plan, nil
		}
	}

	// Not a JSON event object: either invalid JSON or a JSON value of the wrong
	// shape. With repair disabled it cannot be replayed.
	if !repair {
		origEventID, _ := peekOriginal(payload)
		return Plan{
			Kind:            KindSkipped,
			NewEventID:      newID,
			OriginalEventID: origEventID,
			SkipReason:      "payload is not a valid event JSON object and repair is disabled",
		}, nil
	}

	origEventID, origFingerprint := peekOriginal(payload)
	if origEventID != "" {
		meta["original_event_id"] = origEventID
	}
	if origFingerprint != "" {
		meta["original_fingerprint"] = origFingerprint
	}
	meta["original_raw"] = string(payload)
	if json.Valid(payload) {
		meta["original_payload"] = json.RawMessage(append([]byte(nil), payload...))
	}

	ev := model.Event{
		SchemaVersion: model.SchemaVersion,
		EventID:       newID,
		Source:        DefaultSource,
		Type:          DefaultType,
		Severity:      DefaultSeverity,
		Fingerprint:   derivedFingerprint(payload),
		OccurredAt:    replayAt,
		Payload:       map[string]any{ReplayField: meta},
	}
	if err := ev.Validate(); err != nil {
		return Plan{}, fmt.Errorf("synthetic event invalid: %w", err)
	}
	plan := Plan{
		Kind:            KindSynthetic,
		Event:           ev,
		NewEventID:      newID,
		OriginalEventID: origEventID,
	}
	var err error
	plan.Payload, err = json.Marshal(ev)
	if err != nil {
		return Plan{}, fmt.Errorf("marshal replayed event: %w", err)
	}
	return plan, nil
}

// Run reads up to opts.Limit dead_letter records, builds a replayed event for
// each, and (unless DryRun) publishes it to opts.RawTopic. It reports exact
// counts in Summary. Reading and building errors abort the run; a publish error
// aborts as well, because continuing would produce a partial replay while the
// DLQ is left untouched (the run can simply be repeated). In all error cases
// the returned Summary reflects the work done so far.
func Run(ctx context.Context, fetcher Fetcher, producer Producer, opts Options) (Summary, error) {
	opts = opts.withDefaults()

	replayAt := opts.OccurredAt
	pinned := !replayAt.IsZero()
	if !pinned {
		replayAt = opts.Now()
	}
	opts.OccurredAt = replayAt

	started := time.Now()
	sum := Summary{
		DLQTopic:         opts.DLQTopic,
		RawTopic:         opts.RawTopic,
		Mode:             "dry-run",
		Repair:           opts.Repair,
		Limit:            opts.Limit,
		OccurredAt:       replayAt.UTC().Format(time.RFC3339Nano),
		OccurredAtPinned: pinned,
		StartedAt:        started.UTC(),
	}
	if !opts.DryRun {
		sum.Mode = "requeue"
	}
	if a, ok := fetcher.(interface{ Available() int }); ok {
		sum.Available = a.Available()
	}
	finish := func() {
		finished := time.Now()
		sum.FinishedAt = finished.UTC()
		sum.ElapsedMS = finished.Sub(started).Milliseconds()
	}

	logger := opts.Logger
	for {
		if opts.Limit > 0 && sum.Read >= opts.Limit {
			sum.LimitReached = true
			break
		}

		rec, err := fetcher.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			sum.Failed++
			finish()
			return sum, fmt.Errorf("read dead_letter: %w", err)
		}
		sum.Read++

		plan, err := Build(rec, opts)
		if err != nil {
			sum.Failed++
			finish()
			return sum, fmt.Errorf("build replay for %s[%d]@%d: %w", rec.Topic, rec.Partition, rec.Offset, err)
		}
		if plan.Kind == KindSkipped {
			sum.Skipped++
			logger.Warn("dead letter skipped",
				"dlq_topic", rec.Topic, "dlq_partition", rec.Partition, "dlq_offset", rec.Offset,
				"repairs", plan.Repairs, "reason", plan.SkipReason)
			continue
		}

		switch plan.Kind {
		case KindValid:
			sum.Valid++
		case KindRepaired:
			sum.Repaired++
		case KindSynthetic:
			sum.Synthetic++
		}
		if plan.EnvelopeFallback {
			sum.EnvelopeFallback++
		}

		log := logger.With(
			"dlq_topic", rec.Topic, "dlq_partition", rec.Partition, "dlq_offset", rec.Offset,
			"kind", plan.Kind, "new_event_id", plan.NewEventID,
			"original_event_id", plan.OriginalEventID,
			"fingerprint", plan.Event.Fingerprint,
			"occurred_at", plan.Event.OccurredAt.UTC().Format(time.RFC3339Nano),
		)
		if len(plan.Repairs) > 0 {
			log = log.With("repairs", plan.Repairs)
		}

		if opts.DryRun {
			sum.Planned++
			log.Info("dead letter would be replayed",
				"raw_topic", opts.RawTopic, "severity", plan.Event.Severity, "type", plan.Event.Type)
			continue
		}

		if err := producer.Produce(ctx, opts.RawTopic, plan.Event.Fingerprint, plan.Payload); err != nil {
			sum.Failed++
			finish()
			return sum, fmt.Errorf("produce replay for %s[%d]@%d to %s: %w", rec.Topic, rec.Partition, rec.Offset, opts.RawTopic, err)
		}
		sum.Produced++
		log.Info("dead letter replayed",
			"raw_topic", opts.RawTopic, "severity", plan.Event.Severity, "type", plan.Event.Type,
			"payload_bytes", len(plan.Payload))
	}

	finish()
	return sum, nil
}

// decodeEnvelope unwraps a model.DeadLetter record. A record that is not a
// dead-letter envelope, or an envelope with no preserved payload, falls back to
// treating the whole record value as the original payload (fallback=true).
//
// A raw event JSON also has a top-level "payload" field, so payload presence
// alone cannot identify an envelope. Envelope markers (source_topic,
// consumer_group, failed_at, error) are required instead; a raw event that
// happens to be written directly to the DLQ therefore takes the fallback path
// and its own payload is preserved as event payload rather than being replayed
// as a dead-letter envelope.
func decodeEnvelope(raw []byte) (env model.DeadLetter, payload []byte, fallback bool) {
	var e model.DeadLetter
	if err := json.Unmarshal(raw, &e); err == nil && isEnvelope(e) {
		switch {
		case len(e.Payload) > 0:
			return e, append([]byte(nil), e.Payload...), false
		case e.RawPayload != "":
			return e, []byte(e.RawPayload), false
		}
	}
	return e, append([]byte(nil), raw...), true
}

// isEnvelope reports whether the decoded record carries any of the fields that
// only a DeadLetter envelope (never a raw event) has.
func isEnvelope(e model.DeadLetter) bool {
	return e.SourceTopic != "" || e.ConsumerGroup != "" || !e.FailedAt.IsZero() || e.Error != ""
}

// repairEvent fills the minimum Event contract fields and returns the names of
// the fields it had to fix. EventID and OccurredAt are always replaced by the
// replay identity; they are only reported as repairs when the original was
// absent (which would have made the original record invalid).
func repairEvent(ev *model.Event, payload []byte) []string {
	var repairs []string
	if ev.SchemaVersion != model.SchemaVersion {
		repairs = append(repairs, "schema_version")
		ev.SchemaVersion = model.SchemaVersion
	}
	if ev.EventID == "" {
		repairs = append(repairs, "event_id")
	}
	if ev.Source == "" {
		repairs = append(repairs, "source")
		ev.Source = DefaultSource
	}
	if ev.Type == "" {
		repairs = append(repairs, "type")
		ev.Type = DefaultType
	}
	if !validSeverity(ev.Severity) {
		repairs = append(repairs, "severity")
		ev.Severity = DefaultSeverity
	}
	if ev.Fingerprint == "" {
		repairs = append(repairs, "fingerprint")
		ev.Fingerprint = derivedFingerprint(payload)
	}
	if ev.OccurredAt.IsZero() {
		repairs = append(repairs, "occurred_at")
	}
	return repairs
}

func validSeverity(s string) bool {
	switch s {
	case "info", "warning", "critical":
		return true
	default:
		return false
	}
}

// derivedFingerprint gives poison payloads a stable fingerprint so that repeated
// replays of the same bytes are still suppressed inside one aggregation window.
func derivedFingerprint(payload []byte) string {
	sum := sha256.Sum256(payload)
	return "dlq-replay-" + hex.EncodeToString(sum[:8])
}

func setOriginal(meta map[string]any, eventID string, occurredAt time.Time) {
	meta["original_event_id"] = eventID
	if !occurredAt.IsZero() {
		meta["original_occurred_at"] = occurredAt.UTC().Format(time.RFC3339Nano)
	}
}

// peekOriginal is a best-effort extraction of string fields from a payload
// that is not a decodable Event; it only feeds replay provenance metadata.
func peekOriginal(payload []byte) (eventID, fingerprint string) {
	var m map[string]any
	if json.Unmarshal(payload, &m) != nil {
		return "", ""
	}
	if s, ok := m["event_id"].(string); ok {
		eventID = s
	}
	if s, ok := m["fingerprint"].(string); ok {
		fingerprint = s
	}
	return eventID, fingerprint
}
