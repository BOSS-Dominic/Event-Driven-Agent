// Package model defines the wire contracts shared by the gateway, the
// aggregator and the downstream agent. Keep this package free of I/O so that
// the payload rules can be unit-tested without Kafka or Redis.
package model

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// SchemaVersion is the version of the event, incident and dead-letter
// envelopes. Bump it only for breaking changes.
const SchemaVersion = "1.0"

// Event is the normalized form of anything that enters raw_events.
//
// The Alertmanager webhook is the first producer; later producers (cloud
// resource events, vLLM metrics, simulated fault injection) use the same
// envelope.
type Event struct {
	SchemaVersion string         `json:"schema_version"`
	EventID       string         `json:"event_id"`
	Source        string         `json:"source"`
	Type          string         `json:"type"`
	Severity      string         `json:"severity"`
	Fingerprint   string         `json:"fingerprint"`
	OccurredAt    time.Time      `json:"occurred_at"`
	TraceID       string         `json:"trace_id,omitempty"`
	Payload       map[string]any `json:"payload"`
}

// ParseEvent decodes and validates a raw_events record.
func ParseEvent(raw []byte) (Event, error) {
	var ev Event
	if err := json.Unmarshal(raw, &ev); err != nil {
		return Event{}, fmt.Errorf("decode event: %w", err)
	}
	if err := ev.Validate(); err != nil {
		return Event{}, err
	}
	if ev.Payload == nil {
		ev.Payload = map[string]any{}
	}
	return ev, nil
}

// Validate enforces the minimum contract the aggregator relies on. Events
// that fail validation are poison messages and go straight to dead_letter.
func (e Event) Validate() error {
	var missing []string
	if e.SchemaVersion == "" {
		missing = append(missing, "schema_version")
	}
	if e.EventID == "" {
		missing = append(missing, "event_id")
	}
	if e.Source == "" {
		missing = append(missing, "source")
	}
	if e.Type == "" {
		missing = append(missing, "type")
	}
	if e.Severity == "" {
		missing = append(missing, "severity")
	}
	if e.Fingerprint == "" {
		missing = append(missing, "fingerprint")
	}
	if e.OccurredAt.IsZero() {
		missing = append(missing, "occurred_at")
	}
	if len(missing) > 0 {
		return fmt.Errorf("event missing required fields: %v", missing)
	}
	if e.SchemaVersion != SchemaVersion {
		return fmt.Errorf("unsupported event schema_version %q", e.SchemaVersion)
	}
	switch e.Severity {
	case "info", "warning", "critical":
	default:
		return fmt.Errorf("invalid severity %q", e.Severity)
	}
	return nil
}

// Incident is the deduplicated unit handed to the agent. For a windowed
// incident the ID is deterministic on (fingerprint, window_start), so a
// consumer that reprocesses after a crash emits the same incident_id and the
// downstream agent can upsert instead of acting twice.
type Incident struct {
	SchemaVersion string    `json:"schema_version"`
	IncidentID    string    `json:"incident_id"`
	Type          string    `json:"type"`
	Severity      string    `json:"severity"`
	Fingerprint   string    `json:"fingerprint"`
	Source        string    `json:"source"`
	WindowStart   time.Time `json:"window_start"`
	WindowEnd     time.Time `json:"window_end"`
	WindowSeconds int64     `json:"window_seconds"`
	EventCount    int       `json:"event_count"`
	FirstSeen     time.Time `json:"first_seen"`
	LastSeen      time.Time `json:"last_seen"`
	CreatedAt     time.Time `json:"created_at"`
	TraceID       string    `json:"trace_id,omitempty"`
	Event         Event     `json:"event"`
}

// WindowStart returns the UTC-aligned start of the tumbling window that
// contains t.
func WindowStart(t time.Time, window time.Duration) time.Time {
	return t.UTC().Truncate(window)
}

// NewIncident builds the incident for ev.
//
// When window > 0 the incident represents the tumbling window containing the
// event and its ID is deterministic for that window. When window <= 0
// aggregation is disabled (used by the "aggregation off" experiment) and every
// event becomes its own incident, keyed by event_id.
func NewIncident(ev Event, window time.Duration, now time.Time) Incident {
	inc := Incident{
		SchemaVersion: SchemaVersion,
		Type:          ev.Type,
		Severity:      ev.Severity,
		Fingerprint:   ev.Fingerprint,
		Source:        ev.Source,
		EventCount:    1,
		FirstSeen:     ev.OccurredAt.UTC(),
		LastSeen:      ev.OccurredAt.UTC(),
		CreatedAt:     now.UTC(),
		TraceID:       ev.TraceID,
		Event:         ev,
	}

	if window <= 0 {
		inc.IncidentID = uuid.NewSHA1(uuid.NameSpaceURL, []byte("edap:incident:event:"+ev.EventID)).String()
		inc.WindowStart = ev.OccurredAt.UTC()
		inc.WindowEnd = ev.OccurredAt.UTC()
		return inc
	}

	start := WindowStart(ev.OccurredAt, window)
	inc.IncidentID = uuid.NewSHA1(uuid.NameSpaceURL, []byte("edap:incident:window:"+ev.Fingerprint+":"+start.Format(time.RFC3339))).String()
	inc.WindowStart = start
	inc.WindowEnd = start.Add(window)
	inc.WindowSeconds = int64(window / time.Second)
	return inc
}

// DeadLetter is the envelope written to the dead_letter topic when a record
// cannot be processed: invalid JSON/schema (attempts=0) or retries exhausted.
type DeadLetter struct {
	SchemaVersion string          `json:"schema_version"`
	FailedAt      time.Time       `json:"failed_at"`
	SourceTopic   string          `json:"source_topic"`
	Partition     int             `json:"partition"`
	Offset        int64           `json:"offset"`
	ConsumerGroup string          `json:"consumer_group"`
	Key           string          `json:"key,omitempty"`
	Attempts      int             `json:"attempts"`
	Error         string          `json:"error"`
	Payload       json.RawMessage `json:"payload,omitempty"`
	RawPayload    string          `json:"raw_payload,omitempty"`
}

// NewDeadLetter preserves the original record. Valid JSON is embedded as-is
// under payload; unparseable bytes are kept as a JSON string under raw_payload
// so the DLQ record itself is always valid JSON.
func NewDeadLetter(raw []byte, key, topic, group string, partition int, offset int64, attempts int, cause error, now time.Time) DeadLetter {
	dl := DeadLetter{
		SchemaVersion: SchemaVersion,
		FailedAt:      now.UTC(),
		SourceTopic:   topic,
		Partition:     partition,
		Offset:        offset,
		ConsumerGroup: group,
		Key:           key,
		Attempts:      attempts,
	}
	if cause != nil {
		dl.Error = cause.Error()
	}
	if json.Valid(raw) {
		dl.Payload = append(json.RawMessage(nil), raw...)
	} else {
		dl.RawPayload = string(raw)
	}
	return dl
}
