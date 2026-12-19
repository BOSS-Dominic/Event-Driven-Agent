package executor

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// webhookSink is a local httptest webhook receiver that validates and records
// the Slack-compatible JSON payloads the executor POSTs. It is the test double
// for the live scripts/remediation/notify_sink.py sink.
type webhookSink struct {
	mu       sync.Mutex
	server   *httptest.Server
	payloads []map[string]any
	methods  []string
	ctypes   []string
	status   int
}

func newWebhookSink(t *testing.T) *webhookSink {
	t.Helper()
	s := &webhookSink{status: http.StatusOK}
	s.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		var payload map[string]any
		if err := json.Unmarshal(body, &payload); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		text, _ := payload["text"].(string)
		if strings.TrimSpace(text) == "" {
			http.Error(w, "missing text", http.StatusUnprocessableEntity)
			return
		}
		s.mu.Lock()
		s.payloads = append(s.payloads, payload)
		s.methods = append(s.methods, r.Method)
		s.ctypes = append(s.ctypes, r.Header.Get("Content-Type"))
		status := s.status
		s.mu.Unlock()
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(s.server.Close)
	return s
}

func (s *webhookSink) received() []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]map[string]any(nil), s.payloads...)
}

func (s *webhookSink) events() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.payloads))
	for _, p := range s.payloads {
		out = append(out, p["event"].(string))
	}
	return out
}

func (s *webhookSink) notify(t *testing.T) *WebhookNotifier {
	t.Helper()
	n, err := NewWebhookNotifier(s.server.URL+"/webhook", 2*time.Second, discardLogger())
	if err != nil {
		t.Fatalf("NewWebhookNotifier: %v", err)
	}
	return n
}

func TestWebhookNotifierValidation(t *testing.T) {
	for _, raw := range []string{"", "   ", "ftp://example.test/hook", "not-a-url", "://bad", "http://"} {
		if _, err := NewWebhookNotifier(raw, time.Second, nil); err == nil {
			t.Errorf("NewWebhookNotifier(%q) = nil error, want validation error", raw)
		}
	}
	n, err := NewWebhookNotifier("https://hooks.example.test/services/T000/B000/XXXX", 0, nil)
	if err != nil {
		t.Fatalf("valid webhook rejected: %v", err)
	}
	if n.timeout != DefaultNotifyTimeout {
		t.Errorf("default timeout = %v, want %v", n.timeout, DefaultNotifyTimeout)
	}
}

func TestLifecycleNotificationsPendingExecutedFailed(t *testing.T) {
	// Pending: a new action waiting for approval triggers one pending webhook.
	sink := newWebhookSink(t)
	env := newKubeServiceEnv(t, false, 0, nil)
	env.svc.notifier = sink.notify(t)
	seedPendingCPU(env.fake)
	env.ingest("notify-allow", patchPendingCPU())

	got := sink.received()
	if len(got) != 1 {
		t.Fatalf("payloads after pending ingest = %d, want 1", len(got))
	}
	p := got[0]
	if p["event"] != NotificationPending || p["state"] != string(StatePendingApproval) {
		t.Errorf("pending payload event/state = %v/%v", p["event"], p["state"])
	}
	if p["action_id"] != "notify-allow" || p["incident_id"] != "incident-notify-allow" {
		t.Errorf("pending payload ids = %v/%v", p["action_id"], p["incident_id"])
	}
	if p["execution_mode"] != ExecutionModeKubernetes {
		t.Errorf("pending execution_mode = %v", p["execution_mode"])
	}
	text := p["text"].(string)
	for _, want := range []string{"[EDAP executor]", "pending_approval", "notify-allow", "patch_resources", "faults/pending-cpu", "cpu_request", "root cause for notify-allow", "approval required"} {
		if !strings.Contains(text, want) {
			t.Errorf("pending text %q missing %q", text, want)
		}
	}
	ops, ok := p["operations"].([]any)
	if !ok || len(ops) != 1 {
		t.Fatalf("pending operations = %v", p["operations"])
	}
	op0 := ops[0].(map[string]any)
	if op0["operation"] != OperationPatch || op0["namespace"] != "faults" || op0["deployment"] != "pending-cpu" {
		t.Errorf("pending operation = %+v", op0)
	}
	if !strings.HasPrefix(p["sent_at"].(string), "20") || p["source"] != "edap-executor" {
		t.Errorf("pending sent_at/source = %v/%v", p["sent_at"], p["source"])
	}
	if sink.methods[0] != http.MethodPost || !strings.HasPrefix(sink.ctypes[0], "application/json") {
		t.Errorf("request method/content-type = %s/%s", sink.methods[0], sink.ctypes[0])
	}

	// Executed: approving triggers one executed webhook with verification.
	res, err := env.svc.Approve(context.Background(), "notify-allow", "alice", "")
	if err != nil || res.Outcome != OutcomeExecuted {
		t.Fatalf("Approve = %+v, %v", res, err)
	}
	got = sink.received()
	if len(got) != 2 {
		t.Fatalf("payloads after approve = %d, want 2; events=%v", len(got), sink.events())
	}
	e := got[1]
	if e["event"] != NotificationExecuted || e["state"] != string(StateExecuted) {
		t.Errorf("executed payload event/state = %v/%v", e["event"], e["state"])
	}
	ver, ok := e["verification"].(map[string]any)
	if !ok || ver["verified"] != true || ver["rollback_needed"] != false {
		t.Errorf("executed payload verification = %+v", e["verification"])
	}
	etext := e["text"].(string)
	for _, want := range []string{"executed", "verification=verified", "applied and verified 1 operation(s)"} {
		if !strings.Contains(etext, want) {
			t.Errorf("executed text %q missing %q", etext, want)
		}
	}

	// Reject: no notification (only pending/executed/failed are pushed).
	env.ingest("notify-reject", patchPendingCPU())
	before := len(sink.received())
	if _, err := env.svc.Reject(context.Background(), "notify-reject", "bob", "not now"); err != nil {
		t.Fatalf("Reject: %v", err)
	}
	if after := len(sink.received()); after != before {
		t.Errorf("reject produced a notification: %d -> %d payloads", before, after)
	}
}

func TestLifecycleNotificationFailedWithRollbackNeeded(t *testing.T) {
	sink := newWebhookSink(t)
	env := newKubeServiceEnv(t, false, 100*time.Millisecond, nil)
	env.fake.noConverge = true
	env.svc.notifier = sink.notify(t)
	seedPendingCPU(env.fake)

	env.ingest("notify-fail", patchPendingCPU())
	res, err := env.svc.Approve(context.Background(), "notify-fail", "alice", "")
	if err != nil || res.Outcome != OutcomeFailed {
		t.Fatalf("Approve = %+v, %v; want failed", res, err)
	}
	got := sink.received()
	if len(got) != 2 {
		t.Fatalf("payloads = %d, want pending+failed; events=%v", len(got), sink.events())
	}
	f := got[1]
	if f["event"] != NotificationFailed || f["state"] != string(StateFailed) {
		t.Errorf("failed payload event/state = %v/%v", f["event"], f["state"])
	}
	if f["rollback_needed"] != true {
		t.Errorf("failed payload rollback_needed = %v, want true", f["rollback_needed"])
	}
	reason, _ := f["failure_reason"].(string)
	if !strings.HasPrefix(reason, "verification failed:") {
		t.Errorf("failed payload failure_reason = %q", reason)
	}
	text := f["text"].(string)
	for _, want := range []string{"FAILED", "ROLLBACK NEEDED", "verification failed"} {
		if !strings.Contains(text, want) {
			t.Errorf("failed text %q missing %q", text, want)
		}
	}
}

func TestNotificationFailureDoesNotAffectState(t *testing.T) {
	sink := newWebhookSink(t)
	sink.status = http.StatusInternalServerError
	env := newKubeServiceEnv(t, false, 0, nil)
	env.svc.notifier = sink.notify(t)
	seedPendingCPU(env.fake)

	// Pending notification fails (500) but ingest still commits.
	if res := env.ingest("notify-500", patchPendingCPU()); res.Action.State != string(StatePendingApproval) {
		t.Fatalf("state = %q, want pending_approval despite webhook 500", res.Action.State)
	}
	// Executed notification fails (500) but approve still executes and persists.
	res, err := env.svc.Approve(context.Background(), "notify-500", "alice", "")
	if err != nil {
		t.Fatalf("Approve returned error %v; a webhook failure must not fail the approval", err)
	}
	if res.Outcome != OutcomeExecuted || res.Action.State != string(StateExecuted) || res.Action.Verification == nil || !res.Action.Verification.Verified {
		t.Fatalf("approve result = %+v, want executed+verified", res)
	}
	if got := len(sink.received()); got != 2 {
		t.Errorf("webhook attempts = %d, want 2 (pending + executed, both delivered to the 500 sink)", got)
	}
	events := env.auditEvents("notify-500")
	if got, want := auditNames(events), []string{"proposed", "pending_approval", "approved", "executed"}; !equalStrings(got, want) {
		t.Errorf("audit events = %v, want %v", got, want)
	}
}

func TestWebhookTransportErrorRedactsURL(t *testing.T) {
	// Port 1 on localhost refuses connections; the URL contains a secret-looking
	// path that must not appear in the returned error.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	url := srv.URL + "/secret-token-abc123"
	srv.Close() // now the port refuses connections

	n, err := NewWebhookNotifier(url, 500*time.Millisecond, discardLogger())
	if err != nil {
		t.Fatalf("NewWebhookNotifier: %v", err)
	}
	rec := Notification{Event: NotificationPending, ActionID: "a1", IncidentID: "i1", State: string(StatePendingApproval)}
	err = n.Notify(context.Background(), rec)
	if err == nil {
		t.Fatal("Notify returned nil error for a closed sink")
	}
	if strings.Contains(err.Error(), "secret-token-abc123") || strings.Contains(err.Error(), srv.URL) {
		t.Errorf("transport error leaked the webhook URL: %q", err.Error())
	}
	if !strings.Contains(err.Error(), "redacted") {
		t.Errorf("transport error = %q, want redaction hint", err.Error())
	}
}

func TestNotificationTextHasNoSecrets(t *testing.T) {
	// notificationText only uses action/target/verification fields; make sure a
	// token-looking string in a root cause is the only content present and that
	// no configured webhook URL/token is embedded by the notifier itself.
	n := Notification{
		Event:    NotificationExecuted,
		ActionID: "a1", IncidentID: "i1",
		ExecutionMode: ExecutionModeKubernetes,
		Summary:       "applied and verified",
		Verification:  &VerificationResult{Verified: true, Summary: "ok"},
		Operations:    []NotificationOperation{{Operation: OperationPatch, Namespace: "faults", Deployment: "pending-cpu", Params: map[string]any{"cpu_request": "2"}}},
	}
	text := notificationText(n)
	if !strings.Contains(text, "ACTION") && !strings.Contains(text, "action a1") {
		t.Errorf("text = %q", text)
	}
	if strings.Contains(text, "http://") || strings.Contains(text, "https://") {
		t.Errorf("notification text unexpectedly contains a URL: %q", text)
	}
}
