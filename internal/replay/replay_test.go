package replay

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/model"
)

var (
	baseTime   = time.Date(2026, 2, 1, 11, 0, 0, 0, time.UTC)
	replayTime = time.Date(2026, 2, 1, 12, 30, 0, 0, time.UTC)
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func idGen(prefix string) func() string {
	n := 0
	return func() string {
		n++
		return fmt.Sprintf("%s-%d", prefix, n)
	}
}

func testOptions() Options {
	return Options{
		DLQTopic:   "reliability_dlq",
		RawTopic:   "reliability_raw",
		Repair:     true,
		OccurredAt: replayTime,
		NewID:      idGen("replay"),
		Logger:     quietLogger(),
	}
}

func validEventJSON(eventID, fingerprint string, occurred time.Time) []byte {
	ev := model.Event{
		SchemaVersion: model.SchemaVersion,
		EventID:       eventID,
		Source:        "alertmanager",
		Type:          "PodPending",
		Severity:      "warning",
		Fingerprint:   fingerprint,
		OccurredAt:    occurred,
		TraceID:       "trace-1",
		Payload:       map[string]any{"alertname": "PodPending", "namespace": "edap"},
	}
	b, err := json.Marshal(ev)
	if err != nil {
		panic(err)
	}
	return b
}

func dlqRecord(t *testing.T, raw []byte, key string, partition int, offset int64, attempts int, cause error) Record {
	t.Helper()
	env := model.NewDeadLetter(raw, key, "reliability_raw", "reliability-agg", partition, offset, attempts, cause, baseTime)
	b, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal dead letter: %v", err)
	}
	return Record{Topic: "reliability_dlq", Partition: 0, Offset: offset, Key: key, Value: b}
}

// decodePayload returns the payload object of a replayed event (the bytes that
// are published to raw_events), which carries the _replay provenance.
func decodePayload(t *testing.T, b []byte) map[string]any {
	t.Helper()
	var ev struct {
		Payload map[string]any `json:"payload"`
	}
	if err := json.Unmarshal(b, &ev); err != nil {
		t.Fatalf("decode replayed event: %v", err)
	}
	if ev.Payload == nil {
		t.Fatalf("replayed event has no payload object: %s", b)
	}
	return ev.Payload
}

func replayMeta(t *testing.T, payload map[string]any) map[string]any {
	t.Helper()
	meta, ok := payload[ReplayField].(map[string]any)
	if !ok {
		t.Fatalf("payload._replay missing or not an object: %#v", payload[ReplayField])
	}
	return meta
}

func stringSlice(t *testing.T, v any) []string {
	t.Helper()
	raw, ok := v.([]any)
	if !ok {
		t.Fatalf("expected array, got %#v", v)
	}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		s, ok := item.(string)
		if !ok {
			t.Fatalf("expected string array element, got %#v", item)
		}
		out = append(out, s)
	}
	return out
}

func expectStrings(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
}

func expectedDerivedFingerprint(payload []byte) string {
	sum := sha256.Sum256(payload)
	return "dlq-replay-" + hex.EncodeToString(sum[:8])
}

func TestBuildValidEventKeepsPayloadAndAssignsFreshIdentity(t *testing.T) {
	raw := validEventJSON("orig-1", "fp-1", baseTime)
	rec := dlqRecord(t, raw, "fp-1", 2, 7, 0, errors.New("event missing required fields: [severity]"))

	plan, err := Build(rec, testOptions())
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if plan.Kind != KindValid {
		t.Fatalf("kind = %q, want %q", plan.Kind, KindValid)
	}
	if len(plan.Repairs) != 0 {
		t.Fatalf("repairs = %v, want none", plan.Repairs)
	}
	if plan.Event.EventID != "replay-1" {
		t.Fatalf("event_id = %q, want replay-1", plan.Event.EventID)
	}
	if plan.Event.EventID == "orig-1" {
		t.Fatal("replayed event reused the original event_id")
	}
	if !plan.Event.OccurredAt.Equal(replayTime) {
		t.Fatalf("occurred_at = %v, want %v", plan.Event.OccurredAt, replayTime)
	}
	if plan.Event.Fingerprint != "fp-1" || plan.Event.Type != "PodPending" || plan.Event.Source != "alertmanager" || plan.Event.Severity != "warning" || plan.Event.TraceID != "trace-1" {
		t.Fatalf("event fields not preserved: %+v", plan.Event)
	}
	if plan.OriginalEventID != "orig-1" {
		t.Fatalf("original_event_id = %q, want orig-1", plan.OriginalEventID)
	}

	// The produced bytes must be a valid event that the aggregator accepts.
	ev, err := model.ParseEvent(plan.Payload)
	if err != nil {
		t.Fatalf("ParseEvent(replayed) = %v", err)
	}
	if ev.EventID != "replay-1" || ev.Fingerprint != "fp-1" || !ev.OccurredAt.Equal(replayTime) {
		t.Fatalf("replayed event mismatch: %+v", ev)
	}
	if ev.Payload["alertname"] != "PodPending" || ev.Payload["namespace"] != "edap" {
		t.Fatalf("original payload not preserved: %#v", ev.Payload)
	}

	payload := decodePayload(t, plan.Payload)
	meta := replayMeta(t, payload)
	if meta["replay_id"] != "replay-1" {
		t.Fatalf("replay_id = %v, want replay-1", meta["replay_id"])
	}
	if meta["original_event_id"] != "orig-1" {
		t.Fatalf("original_event_id = %v, want orig-1", meta["original_event_id"])
	}
	if meta["original_occurred_at"] != baseTime.Format(time.RFC3339Nano) {
		t.Fatalf("original_occurred_at = %v, want %v", meta["original_occurred_at"], baseTime.Format(time.RFC3339Nano))
	}
	if meta["dlq_topic"] != "reliability_dlq" || meta["dlq_partition"] != float64(0) || meta["dlq_offset"] != float64(7) {
		t.Fatalf("dlq coordinates not recorded: %v / %v / %v", meta["dlq_topic"], meta["dlq_partition"], meta["dlq_offset"])
	}
	if meta["source_topic"] != "reliability_raw" || meta["source_partition"] != float64(2) || meta["source_offset"] != float64(7) {
		t.Fatalf("source coordinates not recorded: %v / %v / %v", meta["source_topic"], meta["source_partition"], meta["source_offset"])
	}
	if meta["source_group"] != "reliability-agg" {
		t.Fatalf("source_group = %v, want reliability-agg", meta["source_group"])
	}
	if meta["attempts"] != float64(0) {
		t.Fatalf("attempts = %v, want 0", meta["attempts"])
	}
	if _, exists := meta["original_payload"]; exists {
		t.Fatal("valid replay should not duplicate the original payload into _replay")
	}
}

func TestBuildRepairsMissingSeverityAndFingerprintDeterministically(t *testing.T) {
	raw := []byte(`{"schema_version":"1.0","event_id":"poison-1","source":"alertmanager","type":"PodPending","occurred_at":"2026-02-01T11:00:00Z","payload":{"poison":true}}`)
	rec := dlqRecord(t, raw, "", 0, 5, 0, errors.New("event missing required fields: [severity fingerprint]"))
	opts := testOptions()

	plan, err := Build(rec, opts)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if plan.Kind != KindRepaired {
		t.Fatalf("kind = %q, want %q", plan.Kind, KindRepaired)
	}
	expectStrings(t, plan.Repairs, []string{"severity", "fingerprint"})
	if plan.Event.Severity != DefaultSeverity {
		t.Fatalf("severity = %q, want %q", plan.Event.Severity, DefaultSeverity)
	}
	wantFP := expectedDerivedFingerprint(raw)
	if plan.Event.Fingerprint != wantFP {
		t.Fatalf("fingerprint = %q, want %q", plan.Event.Fingerprint, wantFP)
	}
	if plan.Event.EventID != "replay-1" {
		t.Fatalf("event_id = %q, want replay-1", plan.Event.EventID)
	}
	if plan.OriginalEventID != "poison-1" {
		t.Fatalf("original_event_id = %q, want poison-1", plan.OriginalEventID)
	}
	if _, err := model.ParseEvent(plan.Payload); err != nil {
		t.Fatalf("repaired event is not valid: %v", err)
	}

	payload := decodePayload(t, plan.Payload)
	meta := replayMeta(t, payload)
	expectStrings(t, stringSlice(t, meta["repairs"]), []string{"severity", "fingerprint"})
	if meta["original_event_id"] != "poison-1" {
		t.Fatalf("original_event_id = %v, want poison-1", meta["original_event_id"])
	}
	origPayload, ok := meta["original_payload"].(map[string]any)
	if !ok || origPayload["event_id"] != "poison-1" {
		t.Fatalf("original_payload not preserved for repaired record: %#v", meta["original_payload"])
	}
	if inner, ok := origPayload["payload"].(map[string]any); !ok || inner["poison"] != true {
		t.Fatalf("original_payload lost its payload: %#v", meta["original_payload"])
	}

	// The same poison payload must derive the same fingerprint on every replay so
	// repeated replays are suppressed inside one aggregation window. Reusing opts
	// continues the deterministic ID sequence (replay-2).
	plan2, err := Build(rec, opts)
	if err != nil {
		t.Fatalf("second Build: %v", err)
	}
	if plan2.Event.EventID != "replay-2" {
		t.Fatalf("second replay event_id = %q, want replay-2", plan2.Event.EventID)
	}
	if plan2.Event.Fingerprint != plan.Event.Fingerprint {
		t.Fatalf("derived fingerprint is not stable: %q vs %q", plan2.Event.Fingerprint, plan.Event.Fingerprint)
	}
	if plan2.Event.EventID == plan.Event.EventID {
		t.Fatalf("second replay reused event_id %q", plan2.Event.EventID)
	}
}

func TestBuildRepairsMinimalEvent(t *testing.T) {
	raw := []byte(`{"schema_version":"0.9","event_id":"old","payload":{"a":"b"}}`)
	rec := dlqRecord(t, raw, "", 0, 1, 0, errors.New("unsupported event schema_version"))

	plan, err := Build(rec, testOptions())
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if plan.Kind != KindRepaired {
		t.Fatalf("kind = %q, want %q", plan.Kind, KindRepaired)
	}
	expectStrings(t, plan.Repairs, []string{"schema_version", "source", "type", "severity", "fingerprint", "occurred_at"})
	if plan.Event.SchemaVersion != model.SchemaVersion || plan.Event.Source != DefaultSource || plan.Event.Type != DefaultType {
		t.Fatalf("repairs incomplete: %+v", plan.Event)
	}
	if plan.Event.Fingerprint != expectedDerivedFingerprint(raw) {
		t.Fatalf("fingerprint = %q, want derived", plan.Event.Fingerprint)
	}
	if plan.OriginalEventID != "old" {
		t.Fatalf("original_event_id = %q, want old", plan.OriginalEventID)
	}
	if _, err := model.ParseEvent(plan.Payload); err != nil {
		t.Fatalf("repaired event is not valid: %v", err)
	}
}

func TestBuildSyntheticForInvalidJSON(t *testing.T) {
	raw := []byte(`{"schema_version":"1.0","event_id":"poison-2","source":"alertmanager"`)
	rec := dlqRecord(t, raw, "", 0, 2, 0, errors.New("decode event: unexpected end of JSON input"))

	plan, err := Build(rec, testOptions())
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if plan.Kind != KindSynthetic {
		t.Fatalf("kind = %q, want %q", plan.Kind, KindSynthetic)
	}
	if plan.Event.Type != DefaultType || plan.Event.Source != DefaultSource || plan.Event.Severity != DefaultSeverity {
		t.Fatalf("synthetic defaults wrong: %+v", plan.Event)
	}
	if plan.Event.Fingerprint != expectedDerivedFingerprint(raw) {
		t.Fatalf("fingerprint = %q, want %q", plan.Event.Fingerprint, expectedDerivedFingerprint(raw))
	}
	if plan.Event.EventID != "replay-1" || !plan.Event.OccurredAt.Equal(replayTime) {
		t.Fatalf("synthetic identity wrong: %+v", plan.Event)
	}
	if _, err := model.ParseEvent(plan.Payload); err != nil {
		t.Fatalf("synthetic event is not valid: %v", err)
	}

	payload := decodePayload(t, plan.Payload)
	meta := replayMeta(t, payload)
	if meta["original_raw"] != string(raw) {
		t.Fatalf("original_raw = %q, want %q", meta["original_raw"], string(raw))
	}
	if _, exists := meta["original_payload"]; exists {
		t.Fatal("invalid JSON must not be stored as original_payload")
	}
	if meta["original_event_id"] != nil {
		t.Fatalf("original_event_id should be absent for invalid JSON, got %v", meta["original_event_id"])
	}
	if meta["dlq_offset"] != float64(2) || meta["dlq_topic"] != "reliability_dlq" {
		t.Fatalf("dlq coordinates not recorded: %v / %v", meta["dlq_topic"], meta["dlq_offset"])
	}
}

func TestBuildSyntheticForNonObjectJSONKeepsOriginal(t *testing.T) {
	raw := []byte(`["not","an","event"]`)
	rec := dlqRecord(t, raw, "", 0, 3, 0, errors.New("decode event: json: cannot unmarshal array into Go value of type model.Event"))

	plan, err := Build(rec, testOptions())
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if plan.Kind != KindSynthetic {
		t.Fatalf("kind = %q, want %q", plan.Kind, KindSynthetic)
	}
	payload := decodePayload(t, plan.Payload)
	meta := replayMeta(t, payload)
	if meta["original_raw"] != string(raw) {
		t.Fatalf("original_raw = %q, want %q", meta["original_raw"], string(raw))
	}
	orig, ok := meta["original_payload"].([]any)
	if !ok || len(orig) != 3 || orig[0] != "not" {
		t.Fatalf("original_payload = %#v, want the original JSON array", meta["original_payload"])
	}
}

func TestBuildEnvelopeFallbackTreatsWholeRecordAsPayload(t *testing.T) {
	raw := validEventJSON("orig-raw", "fp-raw", baseTime)
	// A raw event written straight to the DLQ with no DeadLetter envelope.
	rec := Record{Topic: "reliability_dlq", Partition: 0, Offset: 9, Key: "fp-raw", Value: raw}

	plan, err := Build(rec, testOptions())
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if plan.Kind != KindValid {
		t.Fatalf("kind = %q, want %q", plan.Kind, KindValid)
	}
	if !plan.EnvelopeFallback {
		t.Fatal("expected EnvelopeFallback=true")
	}
	if plan.OriginalEventID != "orig-raw" || plan.Event.EventID != "replay-1" {
		t.Fatalf("identity wrong: original=%q new=%q", plan.OriginalEventID, plan.Event.EventID)
	}
	payload := decodePayload(t, plan.Payload)
	meta := replayMeta(t, payload)
	if meta["envelope_fallback"] != true {
		t.Fatalf("envelope_fallback = %v, want true", meta["envelope_fallback"])
	}
	if _, exists := meta["source_topic"]; exists {
		t.Fatal("fallback record must not invent source coordinates")
	}
}

func TestBuildRepairDisabledSkipsUnreplayable(t *testing.T) {
	opts := testOptions()
	opts.Repair = false

	poison := dlqRecord(t, []byte(`{"schema_version":"1.0","event_id":"p1","source":"s","type":"T","fingerprint":"fp","occurred_at":"2026-02-01T11:00:00Z"}`), "", 0, 1, 0, errors.New("event missing required fields: [severity]"))
	plan, err := Build(poison, opts)
	if err != nil {
		t.Fatalf("Build(poison): %v", err)
	}
	if plan.Kind != KindSkipped {
		t.Fatalf("kind = %q, want %q", plan.Kind, KindSkipped)
	}
	expectStrings(t, plan.Repairs, []string{"severity"})
	if !strings.Contains(plan.SkipReason, "severity") || !strings.Contains(plan.SkipReason, "repair is disabled") {
		t.Fatalf("skip reason = %q", plan.SkipReason)
	}
	if plan.Payload != nil {
		t.Fatal("skipped plan must not carry a payload")
	}

	badJSON := dlqRecord(t, []byte("{oops"), "", 0, 2, 0, errors.New("decode event"))
	plan, err = Build(badJSON, opts)
	if err != nil {
		t.Fatalf("Build(badJSON): %v", err)
	}
	if plan.Kind != KindSkipped || plan.SkipReason == "" {
		t.Fatalf("invalid JSON with repair disabled should be skipped, got %+v", plan)
	}

	valid := dlqRecord(t, validEventJSON("ok-1", "fp-ok", baseTime), "fp-ok", 0, 3, 0, nil)
	plan, err = Build(valid, opts)
	if err != nil {
		t.Fatalf("Build(valid): %v", err)
	}
	if plan.Kind != KindValid {
		t.Fatalf("valid event with repair disabled: kind = %q, want %q", plan.Kind, KindValid)
	}
}

func TestBuildDefaultIDIsUniqueAndPrefixed(t *testing.T) {
	rec := dlqRecord(t, validEventJSON("orig", "fp", baseTime), "fp", 0, 1, 0, nil)
	opts := testOptions()
	opts.NewID = nil // exercise the default generator

	seen := map[string]bool{}
	for i := 0; i < 25; i++ {
		plan, err := Build(rec, opts)
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		if !strings.HasPrefix(plan.Event.EventID, "replay-") {
			t.Fatalf("default event_id = %q, want replay- prefix", plan.Event.EventID)
		}
		if plan.Event.EventID == "orig" {
			t.Fatal("default generator reused original event_id")
		}
		if seen[plan.Event.EventID] {
			t.Fatalf("duplicate event_id %q", plan.Event.EventID)
		}
		seen[plan.Event.EventID] = true
	}
}

// ---------------------------------------------------------------------------
// Run loop with fakes
// ---------------------------------------------------------------------------

type fakeFetcher struct {
	records   []Record
	idx       int
	available int
	calls     int
	errAt     int // 1-based Next call that fails; 0 = never
	err       error
}

func (f *fakeFetcher) Next(ctx context.Context) (Record, error) {
	f.calls++
	if f.err != nil && f.calls == f.errAt {
		return Record{}, f.err
	}
	if err := ctx.Err(); err != nil {
		return Record{}, err
	}
	if f.idx >= len(f.records) {
		return Record{}, io.EOF
	}
	r := f.records[f.idx]
	f.idx++
	return r, nil
}

func (f *fakeFetcher) Available() int { return f.available }

type producedMsg struct {
	topic string
	key   string
	value []byte
}

type fakeProducer struct {
	msgs   []producedMsg
	calls  int
	failAt int // 1-based Produce call that fails; 0 = never
}

func (p *fakeProducer) Produce(_ context.Context, topic, key string, value []byte) error {
	p.calls++
	if p.failAt > 0 && p.calls == p.failAt {
		return errors.New("simulated broker failure")
	}
	p.msgs = append(p.msgs, producedMsg{topic: topic, key: key, value: append([]byte(nil), value...)})
	return nil
}

func threeMixedRecords(t *testing.T) []Record {
	t.Helper()
	valid := dlqRecord(t, validEventJSON("orig-valid", "fp-valid", baseTime), "fp-valid", 1, 10, 3, errors.New("produce incident: simulated failure"))
	repaired := dlqRecord(t, []byte(`{"schema_version":"1.0","event_id":"orig-poison","source":"alertmanager","type":"PodPending","occurred_at":"2026-02-01T11:00:00Z","payload":{"poison":true}}`), "", 0, 11, 0, errors.New("event missing required fields: [severity fingerprint]"))
	synthetic := dlqRecord(t, []byte("{not json"), "", 0, 12, 0, errors.New("decode event: invalid character 'n'"))
	return []Record{valid, repaired, synthetic}
}

func TestRunDryRunReportsWithoutPublishing(t *testing.T) {
	fetcher := &fakeFetcher{records: threeMixedRecords(t), available: 3}
	producer := &fakeProducer{}
	opts := testOptions()
	opts.DryRun = true

	sum, err := Run(context.Background(), fetcher, producer, opts)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if sum.Mode != "dry-run" || !sum.OccurredAtPinned || sum.OccurredAt != replayTime.Format(time.RFC3339Nano) {
		t.Fatalf("summary mode/time wrong: %+v", sum)
	}
	if sum.Available != 3 || sum.Read != 3 || sum.Valid != 1 || sum.Repaired != 1 || sum.Synthetic != 1 {
		t.Fatalf("summary counts wrong: %+v", sum)
	}
	if sum.Planned != 3 || sum.Produced != 0 || sum.Skipped != 0 || sum.Failed != 0 || sum.LimitReached {
		t.Fatalf("dry-run summary counts wrong: %+v", sum)
	}
	if len(producer.msgs) != 0 || producer.calls != 0 {
		t.Fatalf("dry run published %d messages", len(producer.msgs))
	}
	if fetcher.calls != 4 { // 3 records + EOF
		t.Fatalf("fetcher calls = %d, want 4", fetcher.calls)
	}
	if sum.ElapsedMS < 0 || sum.FinishedAt.Before(sum.StartedAt) {
		t.Fatalf("timestamps wrong: %+v", sum)
	}
}

func TestRunRequeuePublishesValidEvents(t *testing.T) {
	records := threeMixedRecords(t)
	fetcher := &fakeFetcher{records: records, available: 3}
	producer := &fakeProducer{}
	opts := testOptions()
	opts.DryRun = false

	sum, err := Run(context.Background(), fetcher, producer, opts)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if sum.Mode != "requeue" || sum.Read != 3 || sum.Produced != 3 || sum.Planned != 0 || sum.Failed != 0 {
		t.Fatalf("requeue summary wrong: %+v", sum)
	}
	if sum.Valid != 1 || sum.Repaired != 1 || sum.Synthetic != 1 || sum.Skipped != 0 {
		t.Fatalf("kind counts wrong: %+v", sum)
	}
	if len(producer.msgs) != 3 {
		t.Fatalf("produced %d messages, want 3", len(producer.msgs))
	}

	// Replay order follows DLQ record order, and keys are the fingerprints used
	// for partitioning (fp-valid, derived poison fp, derived synthetic fp).
	wantFP := []string{
		"fp-valid",
		expectedDerivedFingerprint([]byte(`{"schema_version":"1.0","event_id":"orig-poison","source":"alertmanager","type":"PodPending","occurred_at":"2026-02-01T11:00:00Z","payload":{"poison":true}}`)),
		expectedDerivedFingerprint([]byte("{not json")),
	}
	for i, msg := range producer.msgs {
		if msg.topic != "reliability_raw" {
			t.Fatalf("msg[%d] topic = %q, want reliability_raw", i, msg.topic)
		}
		if msg.key != wantFP[i] {
			t.Fatalf("msg[%d] key = %q, want %q", i, msg.key, wantFP[i])
		}
		ev, err := model.ParseEvent(msg.value)
		if err != nil {
			t.Fatalf("msg[%d] is not a valid event: %v", i, err)
		}
		if ev.EventID != fmt.Sprintf("replay-%d", i+1) {
			t.Fatalf("msg[%d] event_id = %q, want replay-%d", i, ev.EventID, i+1)
		}
		if !ev.OccurredAt.Equal(replayTime) {
			t.Fatalf("msg[%d] occurred_at = %v, want %v", i, ev.OccurredAt, replayTime)
		}
		if ev.EventID == "orig-valid" || ev.EventID == "orig-poison" {
			t.Fatalf("msg[%d] reused original event_id %q", i, ev.EventID)
		}
		payload := decodePayload(t, msg.value)
		meta := replayMeta(t, payload)
		if meta["dlq_offset"] != float64(records[i].Offset) {
			t.Fatalf("msg[%d] dlq_offset = %v, want %d", i, meta["dlq_offset"], records[i].Offset)
		}
	}
}

func TestRunRepeatedReplayGetsNewEventIDAndKeepsFingerprint(t *testing.T) {
	records := threeMixedRecords(t)
	opts := testOptions()
	opts.NewID = nil // default replay-<uuid> generator

	first := &fakeProducer{}
	f1 := &fakeFetcher{records: records, available: 3}
	sum1, err := Run(context.Background(), f1, first, opts)
	if err != nil {
		t.Fatalf("first run: %v", err)
	}
	second := &fakeProducer{}
	f2 := &fakeFetcher{records: records, available: 3}
	sum2, err := Run(context.Background(), f2, second, opts)
	if err != nil {
		t.Fatalf("second run: %v", err)
	}
	if sum1.Produced != 3 || sum2.Produced != 3 {
		t.Fatalf("produced %d / %d, want 3 / 3", sum1.Produced, sum2.Produced)
	}
	for i := range first.msgs {
		ev1, err := model.ParseEvent(first.msgs[i].value)
		if err != nil {
			t.Fatalf("first run msg %d: %v", i, err)
		}
		ev2, err := model.ParseEvent(second.msgs[i].value)
		if err != nil {
			t.Fatalf("second run msg %d: %v", i, err)
		}
		if ev1.EventID == ev2.EventID {
			t.Fatalf("repeated replay of record %d reused event_id %q", i, ev1.EventID)
		}
		if ev1.Fingerprint != ev2.Fingerprint {
			t.Fatalf("repeated replay of record %d changed fingerprint: %q vs %q", i, ev1.Fingerprint, ev2.Fingerprint)
		}
		if first.msgs[i].key != second.msgs[i].key {
			t.Fatalf("repeated replay of record %d changed key: %q vs %q", i, first.msgs[i].key, second.msgs[i].key)
		}
	}
}

func TestRunLimitCountsReadRecords(t *testing.T) {
	records := make([]Record, 0, 5)
	for i := 0; i < 5; i++ {
		records = append(records, dlqRecord(t, validEventJSON(fmt.Sprintf("e-%d", i), fmt.Sprintf("fp-%d", i), baseTime), fmt.Sprintf("fp-%d", i), 0, int64(i), 0, nil))
	}

	t.Run("limit below backlog", func(t *testing.T) {
		fetcher := &fakeFetcher{records: records, available: 5}
		producer := &fakeProducer{}
		opts := testOptions()
		opts.Limit = 2
		sum, err := Run(context.Background(), fetcher, producer, opts)
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if sum.Read != 2 || sum.Produced != 2 || !sum.LimitReached || sum.Available != 5 {
			t.Fatalf("summary = %+v", sum)
		}
		if fetcher.calls != 2 {
			t.Fatalf("fetcher calls = %d, want 2 (must stop at limit)", fetcher.calls)
		}
	})

	t.Run("limit equal to backlog", func(t *testing.T) {
		fetcher := &fakeFetcher{records: records, available: 5}
		producer := &fakeProducer{}
		opts := testOptions()
		opts.Limit = 5
		sum, err := Run(context.Background(), fetcher, producer, opts)
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if sum.Read != 5 || sum.Produced != 5 || !sum.LimitReached {
			t.Fatalf("summary = %+v", sum)
		}
	})

	t.Run("limit above backlog", func(t *testing.T) {
		fetcher := &fakeFetcher{records: records, available: 5}
		producer := &fakeProducer{}
		opts := testOptions()
		opts.Limit = 10
		sum, err := Run(context.Background(), fetcher, producer, opts)
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if sum.Read != 5 || sum.Produced != 5 || sum.LimitReached {
			t.Fatalf("summary = %+v", sum)
		}
	})
}

func TestRunDryRunWithRepairDisabledCountsSkips(t *testing.T) {
	records := []Record{
		dlqRecord(t, validEventJSON("ok", "fp-ok", baseTime), "fp-ok", 0, 1, 0, nil),
		dlqRecord(t, []byte(`{"schema_version":"1.0","event_id":"bad","source":"s","type":"T","fingerprint":"fp-bad","occurred_at":"2026-02-01T11:00:00Z"}`), "", 0, 2, 0, errors.New("event missing required fields: [severity]")),
		dlqRecord(t, []byte("{oops"), "", 0, 3, 0, errors.New("decode event")),
	}
	fetcher := &fakeFetcher{records: records, available: 3}
	producer := &fakeProducer{}
	opts := testOptions()
	opts.Repair = false
	opts.DryRun = true

	sum, err := Run(context.Background(), fetcher, producer, opts)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if sum.Read != 3 || sum.Valid != 1 || sum.Repaired != 0 || sum.Synthetic != 0 || sum.Skipped != 2 || sum.Planned != 1 || sum.Produced != 0 {
		t.Fatalf("summary = %+v", sum)
	}
	if len(producer.msgs) != 0 {
		t.Fatalf("dry run published %d messages", len(producer.msgs))
	}
}

func TestRunRequeueRepairDisabledSkipsPoison(t *testing.T) {
	records := []Record{
		dlqRecord(t, validEventJSON("ok", "fp-ok", baseTime), "fp-ok", 0, 1, 0, nil),
		dlqRecord(t, []byte("{oops"), "", 0, 2, 0, errors.New("decode event")),
	}
	fetcher := &fakeFetcher{records: records, available: 2}
	producer := &fakeProducer{}
	opts := testOptions()
	opts.Repair = false

	sum, err := Run(context.Background(), fetcher, producer, opts)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if sum.Read != 2 || sum.Valid != 1 || sum.Skipped != 1 || sum.Produced != 1 || sum.Failed != 0 {
		t.Fatalf("summary = %+v", sum)
	}
	if len(producer.msgs) != 1 || producer.msgs[0].key != "fp-ok" {
		t.Fatalf("produced messages = %+v", producer.msgs)
	}
}

func TestRunProduceFailureAbortsAndReportsProgress(t *testing.T) {
	records := threeMixedRecords(t)
	fetcher := &fakeFetcher{records: records, available: 3}
	producer := &fakeProducer{failAt: 2}
	opts := testOptions()

	sum, err := Run(context.Background(), fetcher, producer, opts)
	if err == nil {
		t.Fatal("expected an error when the second produce fails")
	}
	if !strings.Contains(err.Error(), "simulated broker failure") || !strings.Contains(err.Error(), "produce replay") {
		t.Fatalf("unexpected error: %v", err)
	}
	if sum.Read != 2 || sum.Produced != 1 || sum.Failed != 1 {
		t.Fatalf("summary = %+v", sum)
	}
	if fetcher.calls != 2 {
		t.Fatalf("fetcher calls = %d, want 2 (abort after publish failure)", fetcher.calls)
	}
	if len(producer.msgs) != 1 {
		t.Fatalf("published %d messages, want 1", len(producer.msgs))
	}
}

func TestRunFetchErrorAbortsAndReportsProgress(t *testing.T) {
	records := threeMixedRecords(t)
	fetcher := &fakeFetcher{records: records, available: 3, errAt: 2, err: errors.New("partition connection reset")}
	producer := &fakeProducer{}
	opts := testOptions()

	sum, err := Run(context.Background(), fetcher, producer, opts)
	if err == nil {
		t.Fatal("expected an error when the fetcher fails")
	}
	if !strings.Contains(err.Error(), "read dead_letter") || !strings.Contains(err.Error(), "partition connection reset") {
		t.Fatalf("unexpected error: %v", err)
	}
	if sum.Read != 1 || sum.Produced != 1 || sum.Failed != 1 {
		t.Fatalf("summary = %+v", sum)
	}
}

func TestRunHonoursContextCancellation(t *testing.T) {
	records := threeMixedRecords(t)
	fetcher := &fakeFetcher{records: records, available: 3}
	producer := &fakeProducer{}
	opts := testOptions()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	sum, err := Run(ctx, fetcher, producer, opts)
	if err == nil {
		t.Fatal("expected an error for a cancelled context")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if sum.Read != 0 || sum.Failed != 1 || len(producer.msgs) != 0 {
		t.Fatalf("summary = %+v, produced = %d", sum, len(producer.msgs))
	}
}

func TestRunDryRunDoesNotRequireProducer(t *testing.T) {
	fetcher := &fakeFetcher{records: threeMixedRecords(t), available: 3}
	opts := testOptions()
	opts.DryRun = true

	sum, err := Run(context.Background(), fetcher, nil, opts)
	if err != nil {
		t.Fatalf("Run with nil producer in dry-run: %v", err)
	}
	if sum.Planned != 3 || sum.Produced != 0 {
		t.Fatalf("summary = %+v", sum)
	}
}
