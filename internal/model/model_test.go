package model

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

const sampleWebhook = `{
  "version": "4",
  "groupKey": "{}:{alertname=\"KubePodPendingFault\"}",
  "truncatedAlerts": 0,
  "status": "firing",
  "receiver": "webhook",
  "groupLabels": {"alertname": "KubePodPendingFault"},
  "commonLabels": {
    "alertname": "KubePodPendingFault",
    "namespace": "faults",
    "pod": "pending-cpu-abc",
    "container": "app",
    "severity": "warning"
  },
  "commonAnnotations": {"summary": "Pod pending-cpu-abc is Pending"},
  "externalURL": "http://monitoring-kube-prometheus-alertmanager:9093",
  "alerts": [
    {
      "status": "firing",
      "labels": {
        "alertname": "KubePodPendingFault",
        "namespace": "faults",
        "pod": "pending-cpu-abc",
        "container": "app",
        "severity": "warning"
      },
      "annotations": {"summary": "Pod pending-cpu-abc is Pending"},
      "startsAt": "2026-12-19T10:00:00Z",
      "endsAt": "0001-01-01T00:00:00Z",
      "generatorURL": "http://prometheus/graph",
      "fingerprint": "abc123"
    },
    {
      "status": "resolved",
      "labels": {
        "alertname": "KubePodPendingFault",
        "namespace": "faults",
        "pod": "pending-cpu-abc"
      },
      "annotations": {},
      "startsAt": "2026-12-19T09:00:00Z",
      "endsAt": "2026-12-19T09:30:00Z",
      "fingerprint": "abc123"
    }
  ]
}`

func TestParseAlertmanager(t *testing.T) {
	parsed, err := ParseAlertmanager([]byte(sampleWebhook))
	if err != nil {
		t.Fatalf("ParseAlertmanager: %v", err)
	}
	if len(parsed.Events) != 1 {
		t.Fatalf("got %d events, want 1", len(parsed.Events))
	}
	if parsed.Ignored != 1 {
		t.Fatalf("got %d ignored alerts, want 1 (the resolved alert)", parsed.Ignored)
	}

	ev := parsed.Events[0]
	if ev.Source != "alertmanager" {
		t.Errorf("source = %q, want alertmanager", ev.Source)
	}
	if ev.Type != "pod_pending" {
		t.Errorf("type = %q, want pod_pending", ev.Type)
	}
	if ev.Severity != "warning" {
		t.Errorf("severity = %q, want warning", ev.Severity)
	}
	if ev.SchemaVersion != SchemaVersion {
		t.Errorf("schema_version = %q, want %q", ev.SchemaVersion, SchemaVersion)
	}
	if want := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC); !ev.OccurredAt.Equal(want) {
		t.Errorf("occurred_at = %s, want %s", ev.OccurredAt, want)
	}
	wantFingerprint := "alertname=KubePodPendingFault;container=app;namespace=faults;pod=pending-cpu-abc;severity=warning"
	if ev.Fingerprint != wantFingerprint {
		t.Errorf("fingerprint = %q, want %q", ev.Fingerprint, wantFingerprint)
	}
	if err := ev.Validate(); err != nil {
		t.Errorf("normalized event fails validation: %v", err)
	}
	if ev.Payload["alertname"] != "KubePodPendingFault" {
		t.Errorf("payload alertname = %v", ev.Payload["alertname"])
	}
	if ev.Payload["status"] != "firing" {
		t.Errorf("payload status = %v", ev.Payload["status"])
	}
	if _, ok := ev.Payload["annotations"]; !ok {
		t.Errorf("payload missing annotations")
	}
}

func TestParseAlertmanagerDeterministicEventID(t *testing.T) {
	first, err := ParseAlertmanager([]byte(sampleWebhook))
	if err != nil {
		t.Fatalf("ParseAlertmanager: %v", err)
	}
	// A redelivery of the same notification must parse to the same event.
	second, err := ParseAlertmanager([]byte(sampleWebhook))
	if err != nil {
		t.Fatalf("ParseAlertmanager: %v", err)
	}
	if first.Events[0].EventID != second.Events[0].EventID {
		t.Fatalf("event_id changed across retries: %q vs %q", first.Events[0].EventID, second.Events[0].EventID)
	}
	if first.Events[0].EventID == "" {
		t.Fatal("event_id is empty")
	}
}

func TestParseAlertmanagerRefiringGetsNewEventID(t *testing.T) {
	refired := strings.Replace(sampleWebhook, `"startsAt": "2026-12-19T10:00:00Z"`, `"startsAt": "2026-12-19T11:00:00Z"`, 1)
	first, err := ParseAlertmanager([]byte(sampleWebhook))
	if err != nil {
		t.Fatalf("ParseAlertmanager: %v", err)
	}
	second, err := ParseAlertmanager([]byte(refired))
	if err != nil {
		t.Fatalf("ParseAlertmanager: %v", err)
	}
	if first.Events[0].EventID == second.Events[0].EventID {
		t.Fatal("a later firing (new startsAt) must get a new event_id")
	}
}

func TestParseAlertmanagerOnlyResolved(t *testing.T) {
	payload := `{"alerts":[{"status":"resolved","labels":{"alertname":"KubePodPendingFault"},"startsAt":"2026-12-19T09:00:00Z"}]}`
	parsed, err := ParseAlertmanager([]byte(payload))
	if err != nil {
		t.Fatalf("ParseAlertmanager: %v", err)
	}
	if len(parsed.Events) != 0 {
		t.Fatalf("got %d events, want 0", len(parsed.Events))
	}
	if parsed.Ignored != 1 {
		t.Fatalf("ignored = %d, want 1", parsed.Ignored)
	}
}

func TestParseAlertmanagerInvalidJSON(t *testing.T) {
	if _, err := ParseAlertmanager([]byte("{not json")); err == nil {
		t.Fatal("expected an error for invalid JSON")
	}
}

func TestParseAlertmanagerMissingStartsAtIgnored(t *testing.T) {
	// A wall-clock fallback would give each retry a different event_id and
	// bypass idempotency, so an alert without startsAt must be ignored.
	payload := `{"alerts":[{"status":"firing","labels":{"alertname":"KubePodPendingFault","namespace":"faults","pod":"p"}}]}`
	parsed, err := ParseAlertmanager([]byte(payload))
	if err != nil {
		t.Fatalf("ParseAlertmanager: %v", err)
	}
	if len(parsed.Events) != 0 {
		t.Fatalf("got %d events, want 0 when startsAt is missing", len(parsed.Events))
	}
	if parsed.Ignored != 1 {
		t.Fatalf("ignored = %d, want 1", parsed.Ignored)
	}
}

func TestAlertTypeMapping(t *testing.T) {
	parsed, err := ParseAlertmanager([]byte(sampleWebhook))
	if err != nil {
		t.Fatalf("ParseAlertmanager: %v", err)
	}
	if parsed.Events[0].Type != "pod_pending" {
		t.Fatalf("type = %q, want pod_pending", parsed.Events[0].Type)
	}

	cases := map[string]string{
		"KubePodPendingFault":       "pod_pending",
		"KubePodCrashLoopFault":     "crashloop_backoff",
		"KubePodOOMKilledFault":     "oom_killed",
		"KubePodImagePullFault":     "image_pull_backoff",
		"KubePVCPendingFault":       "pvc_pending",
		"KubeKafkaConsumerLagFault": "consumer_lag",
		"KubeHTTP5xxFault":          "http_5xx",
		"VLLMTTFTDegradation":       "ttft_degradation",
		"SomeUnknownFault":          "some_unknown",
		"HTTPRequestDuration":       "http_request_duration",
		"Fault":                     "unknown",
		"---":                       "unknown",
	}
	for alertname, want := range cases {
		if got := alertType(alertname); got != want {
			t.Errorf("alertType(%q) = %q, want %q", alertname, got, want)
		}
	}
}

func TestNormalizeSeverity(t *testing.T) {
	cases := map[string]string{
		"critical": "critical",
		"error":    "critical",
		"info":     "info",
		"none":     "info",
		"warning":  "warning",
		"":         "warning",
		"weird":    "warning",
	}
	for in, want := range cases {
		if got := normalizeSeverity(in); got != want {
			t.Errorf("normalizeSeverity(%q) = %q, want %q", in, got, want)
		}
	}
}

func validEvent() Event {
	return Event{
		SchemaVersion: SchemaVersion,
		EventID:       "7f0d4f7c-7c1e-4c2a-9a9f-2d0e6f0a1b2c",
		Source:        "alertmanager",
		Type:          "pod_pending",
		Severity:      "warning",
		Fingerprint:   "alertname=KubePodPendingFault;namespace=faults;pod=p",
		OccurredAt:    time.Date(2026, 12, 19, 10, 7, 31, 0, time.UTC),
		TraceID:       "trace-1",
		Payload:       map[string]any{"alertname": "KubePodPendingFault"},
	}
}

func TestEventValidate(t *testing.T) {
	if err := validEvent().Validate(); err != nil {
		t.Fatalf("valid event rejected: %v", err)
	}

	mutations := map[string]func(*Event){
		"missing schema_version": func(e *Event) { e.SchemaVersion = "" },
		"unsupported version":    func(e *Event) { e.SchemaVersion = "2.0" },
		"missing event_id":       func(e *Event) { e.EventID = "" },
		"missing source":         func(e *Event) { e.Source = "" },
		"missing type":           func(e *Event) { e.Type = "" },
		"missing severity":       func(e *Event) { e.Severity = "" },
		"invalid severity":       func(e *Event) { e.Severity = "fatal" },
		"missing fingerprint":    func(e *Event) { e.Fingerprint = "" },
		"missing occurred_at":    func(e *Event) { e.OccurredAt = time.Time{} },
	}
	for name, mutate := range mutations {
		e := validEvent()
		mutate(&e)
		if err := e.Validate(); err == nil {
			t.Errorf("%s: expected validation error", name)
		}
	}
}

func TestParseEvent(t *testing.T) {
	raw, err := json.Marshal(validEvent())
	if err != nil {
		t.Fatal(err)
	}
	ev, err := ParseEvent(raw)
	if err != nil {
		t.Fatalf("ParseEvent: %v", err)
	}
	if ev.EventID != validEvent().EventID {
		t.Errorf("event_id = %q", ev.EventID)
	}

	if _, err := ParseEvent([]byte("{broken")); err == nil {
		t.Error("expected decode error")
	}
	if _, err := ParseEvent([]byte(`{"event_id":"x"}`)); err == nil {
		t.Error("expected validation error for missing fields")
	}
	// A message with a valid envelope but no payload is repaired to an empty
	// object instead of failing.
	noPayload := `{"schema_version":"1.0","event_id":"e","source":"mock","type":"pod_pending","severity":"warning","fingerprint":"fp","occurred_at":"2026-12-19T10:00:00Z"}`
	ev, err = ParseEvent([]byte(noPayload))
	if err != nil {
		t.Fatalf("ParseEvent without payload: %v", err)
	}
	if ev.Payload == nil {
		t.Error("payload should be initialized to an empty map")
	}
}

func TestNewIncidentWindowed(t *testing.T) {
	ev := validEvent()
	window := 5 * time.Minute
	now1 := time.Date(2026, 12, 19, 10, 8, 0, 0, time.UTC)
	now2 := now1.Add(time.Second)

	inc1 := NewIncident(ev, window, now1)
	inc2 := NewIncident(ev, window, now2)

	wantStart := time.Date(2026, 12, 19, 10, 5, 0, 0, time.UTC)
	if !inc1.WindowStart.Equal(wantStart) {
		t.Errorf("window_start = %s, want %s", inc1.WindowStart, wantStart)
	}
	if !inc1.WindowEnd.Equal(wantStart.Add(window)) {
		t.Errorf("window_end = %s, want %s", inc1.WindowEnd, wantStart.Add(window))
	}
	if inc1.WindowSeconds != 300 {
		t.Errorf("window_seconds = %d, want 300", inc1.WindowSeconds)
	}
	if inc1.EventCount != 1 {
		t.Errorf("event_count = %d, want 1", inc1.EventCount)
	}
	if !inc1.FirstSeen.Equal(ev.OccurredAt) || !inc1.LastSeen.Equal(ev.OccurredAt) {
		t.Errorf("first/last seen = %s/%s, want occurred_at", inc1.FirstSeen, inc1.LastSeen)
	}
	if inc1.IncidentID != inc2.IncidentID {
		t.Errorf("incident_id must be deterministic for the same fingerprint+window: %q vs %q", inc1.IncidentID, inc2.IncidentID)
	}

	// Another event in the same window (different event_id) maps to the same
	// incident id.
	ev2 := ev
	ev2.EventID = "another-event"
	ev2.OccurredAt = ev.OccurredAt.Add(2 * time.Minute)
	inc3 := NewIncident(ev2, window, now1)
	if inc3.IncidentID != inc1.IncidentID {
		t.Errorf("same window incident id changed: %q vs %q", inc3.IncidentID, inc1.IncidentID)
	}

	// The next window gets a new incident id.
	ev3 := ev
	ev3.EventID = "next-window"
	ev3.OccurredAt = ev.OccurredAt.Add(5 * time.Minute)
	inc4 := NewIncident(ev3, window, now1)
	if inc4.IncidentID == inc1.IncidentID {
		t.Error("next window must have a different incident_id")
	}

	// A different fingerprint in the same window is a separate incident.
	ev4 := ev
	ev4.Fingerprint = "other-fingerprint"
	if NewIncident(ev4, window, now1).IncidentID == inc1.IncidentID {
		t.Error("different fingerprint must have a different incident_id")
	}
}

func TestNewIncidentUnwindowed(t *testing.T) {
	ev := validEvent()
	inc := NewIncident(ev, 0, time.Now())
	if inc.WindowSeconds != 0 {
		t.Errorf("window_seconds = %d, want 0 when aggregation is disabled", inc.WindowSeconds)
	}
	if !inc.WindowStart.Equal(ev.OccurredAt) {
		t.Errorf("window_start = %s, want occurred_at %s", inc.WindowStart, ev.OccurredAt)
	}

	ev2 := ev
	ev2.EventID = "other-event"
	if NewIncident(ev2, 0, time.Now()).IncidentID == inc.IncidentID {
		t.Error("aggregation off must produce one incident per event")
	}
}

func TestDeadLetterPreservesPayload(t *testing.T) {
	raw := []byte(`{"schema_version":"1.0","event_id":"e1"}`)
	now := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	dl := NewDeadLetter(raw, "fp", "raw_events", "aggregator", 2, 42, 3, errString("boom"), now)

	if dl.SourceTopic != "raw_events" || dl.Partition != 2 || dl.Offset != 42 {
		t.Errorf("source metadata not preserved: %+v", dl)
	}
	if dl.Attempts != 3 || dl.Error != "boom" {
		t.Errorf("attempts/error = %d/%q", dl.Attempts, dl.Error)
	}
	if string(dl.Payload) != string(raw) {
		t.Errorf("payload = %s, want original bytes", dl.Payload)
	}
	encoded, err := json.Marshal(dl)
	if err != nil {
		t.Fatalf("marshal dead letter: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("dead letter is not valid JSON: %v", err)
	}
	if _, ok := decoded["payload"]; !ok {
		t.Error("dead letter lost payload field")
	}
}

func TestDeadLetterInvalidPayload(t *testing.T) {
	raw := []byte("not json at all")
	dl := NewDeadLetter(raw, "", "raw_events", "aggregator", 0, 7, 0, errString("decode event"), time.Now())
	if dl.RawPayload != string(raw) {
		t.Errorf("raw_payload = %q, want %q", dl.RawPayload, raw)
	}
	if dl.Payload != nil {
		t.Errorf("payload should be empty for invalid JSON, got %s", dl.Payload)
	}
	encoded, err := json.Marshal(dl)
	if err != nil {
		t.Fatalf("marshal dead letter: %v", err)
	}
	if !json.Valid(encoded) {
		t.Error("dead letter envelope must be valid JSON")
	}
}

type errString string

func (e errString) Error() string { return string(e) }
