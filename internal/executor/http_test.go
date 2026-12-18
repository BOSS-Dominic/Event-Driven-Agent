package executor

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/audit"
)

type actionEnvelope struct {
	Action     ActionRecord `json:"action"`
	Outcome    string       `json:"outcome"`
	Idempotent bool         `json:"idempotent"`
}

type listEnvelope struct {
	Actions []ActionRecord `json:"actions"`
	Count   int            `json:"count"`
	Limit   int            `json:"limit"`
}

type auditEnvelope struct {
	Events []audit.Event `json:"events"`
	Count  int           `json:"count"`
	Limit  int           `json:"limit"`
}

type errorEnvelope struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}

type healthEnvelope struct {
	Status      string `json:"status"`
	Database    string `json:"database"`
	AutoApprove bool   `json:"auto_approve"`
}

type httpEnv struct {
	*testEnv
	srv *httptest.Server
}

func newHTTPEnv(t *testing.T, autoApprove bool) *httpEnv {
	t.Helper()
	env := newTestEnv(t, autoApprove)
	srv := httptest.NewServer(NewAPI(env.svc, discardLogger()).Handler())
	t.Cleanup(srv.Close)
	return &httpEnv{testEnv: env, srv: srv}
}

// request performs one HTTP call. body == "" sends no body.
func (h *httpEnv) request(t *testing.T, method, path, body string) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, h.srv.URL+path, reader)
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, path, err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := h.srv.Client().Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s %s response: %v", method, path, err)
	}
	return resp.StatusCode, raw
}

func decodeBody[T any](t *testing.T, raw []byte) T {
	t.Helper()
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode response %q: %v", raw, err)
	}
	return out
}

func TestHTTPHealthz(t *testing.T) {
	env := newHTTPEnv(t, false)
	status, raw := env.request(t, "GET", "/healthz", "")
	if status != http.StatusOK {
		t.Fatalf("GET /healthz status = %d, body = %s", status, raw)
	}
	health := decodeBody[healthEnvelope](t, raw)
	if health.Status != "ok" || health.Database != "ok" || health.AutoApprove {
		t.Errorf("health = %+v, want ok/ok/auto_approve=false", health)
	}

	auto := newHTTPEnv(t, true)
	status, raw = auto.request(t, "GET", "/healthz", "")
	if status != http.StatusOK {
		t.Fatalf("auto GET /healthz status = %d", status)
	}
	if health := decodeBody[healthEnvelope](t, raw); !health.AutoApprove {
		t.Errorf("auto health = %+v, want auto_approve=true", health)
	}
}

// pingFailStore makes GET /healthz fail without touching the rest of the API.
type pingFailStore struct {
	Store
	err error
}

func (s pingFailStore) Ping(context.Context) error { return s.err }

func TestHTTPHealthzDegradedWhenStoreUnreachable(t *testing.T) {
	store := pingFailStore{Store: NewMemoryStore(), err: errors.New("postgres is down")}
	svc := NewService(store, nil, NewMetrics(), ServiceConfig{}, discardLogger())
	srv := httptest.NewServer(NewAPI(svc, discardLogger()).Handler())
	defer srv.Close()

	resp, err := srv.Client().Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503; body = %s", resp.StatusCode, raw)
	}
	health := decodeBody[healthEnvelope](t, raw)
	if health.Status != "degraded" || health.Database != "unavailable" {
		t.Errorf("health = %+v, want degraded/unavailable", health)
	}
	if strings.Contains(string(raw), "postgres is down") {
		t.Errorf("health response leaked the internal error: %s", raw)
	}
}

func TestHTTPGetActionAndList(t *testing.T) {
	env := newHTTPEnv(t, false)
	env.ingestFixture("action_pod_pending.json", 0, 1)
	env.ingestFixture("action_no_approval.json", 0, 2) // policy auto-executes
	podID := "937a9058-e076-588e-8e65-27d72ef3dc7e"

	status, raw := env.request(t, "GET", "/actions/"+podID, "")
	if status != http.StatusOK {
		t.Fatalf("GET /actions/{id} status = %d, body = %s", status, raw)
	}
	rec := decodeBody[ActionRecord](t, raw)
	if rec.ActionID != podID || rec.State != string(StatePendingApproval) {
		t.Errorf("GET action = %+v", rec)
	}
	if rec.Source != (SourceRef{Topic: "actions_test", Partition: 0, Offset: 1}) {
		t.Errorf("GET action source = %+v", rec.Source)
	}
	if len(rec.ProposedActions) != 2 || len(rec.Message) == 0 {
		t.Errorf("GET action proposed_actions=%d message_bytes=%d", len(rec.ProposedActions), len(rec.Message))
	}
	if rec.ApprovedAt != nil || rec.ExecutedAt != nil {
		t.Errorf("pending action has decision timestamps: %+v", rec)
	}

	status, raw = env.request(t, "GET", "/actions/does-not-exist", "")
	if status != http.StatusNotFound {
		t.Fatalf("GET missing action status = %d, want 404; body = %s", status, raw)
	}
	errBody := decodeBody[errorEnvelope](t, raw)
	if errBody.Error != "not_found" || !strings.Contains(errBody.Message, "does-not-exist") {
		t.Errorf("404 body = %+v", errBody)
	}

	// List: newest first (action_no_approval was ingested second), everything.
	status, raw = env.request(t, "GET", "/actions", "")
	if status != http.StatusOK {
		t.Fatalf("GET /actions status = %d, body = %s", status, raw)
	}
	list := decodeBody[listEnvelope](t, raw)
	if list.Count != 2 || len(list.Actions) != 2 || list.Limit != DefaultActionsLimit {
		t.Errorf("list = count:%d len:%d limit:%d", list.Count, len(list.Actions), list.Limit)
	}
	if list.Actions[0].ActionID != "72abe9d1-d211-57b6-bafa-a0580dd30cbe" || list.Actions[1].ActionID != podID {
		t.Errorf("list order = %v", ids(list.Actions))
	}

	status, raw = env.request(t, "GET", "/actions?state=executed", "")
	if status != http.StatusOK {
		t.Fatalf("GET /actions?state=executed status = %d, body = %s", status, raw)
	}
	filtered := decodeBody[listEnvelope](t, raw)
	if filtered.Count != 1 || filtered.Actions[0].ActionID != "72abe9d1-d211-57b6-bafa-a0580dd30cbe" {
		t.Errorf("state filtered list = %v", ids(filtered.Actions))
	}

	status, raw = env.request(t, "GET", "/actions?limit=1", "")
	if status != http.StatusOK {
		t.Fatalf("GET /actions?limit=1 status = %d", status)
	}
	if one := decodeBody[listEnvelope](t, raw); one.Count != 1 || one.Limit != 1 {
		t.Errorf("limit=1 list = count:%d limit:%d", one.Count, one.Limit)
	}

	status, raw = env.request(t, "GET", "/actions?limit=9999", "")
	if status != http.StatusOK {
		t.Fatalf("GET /actions?limit=9999 status = %d", status)
	}
	if clamped := decodeBody[listEnvelope](t, raw); clamped.Limit != MaxActionsLimit {
		t.Errorf("limit=9999 limit = %d, want %d", clamped.Limit, MaxActionsLimit)
	}

	for _, query := range []string{"state=bogus", "limit=abc", "limit=0", "limit=-3"} {
		status, raw = env.request(t, "GET", "/actions?"+query, "")
		if status != http.StatusBadRequest {
			t.Errorf("GET /actions?%s status = %d, want 400; body = %s", query, status, raw)
		}
		if body := decodeBody[errorEnvelope](t, raw); body.Error != "bad_request" {
			t.Errorf("GET /actions?%s error body = %+v", query, body)
		}
	}
}

func TestHTTPApproveFlow(t *testing.T) {
	env := newHTTPEnv(t, false)
	podID := "937a9058-e076-588e-8e65-27d72ef3dc7e"
	env.ingestFixture("action_pod_pending.json", 1, 7)

	status, raw := env.request(t, "POST", "/actions/"+podID+"/approve", `{"approver":"alice","note":"looks right"}`)
	if status != http.StatusOK {
		t.Fatalf("POST approve status = %d, body = %s", status, raw)
	}
	approved := decodeBody[actionEnvelope](t, raw)
	if approved.Outcome != OutcomeExecuted || approved.Idempotent {
		t.Errorf("approve outcome/idempotent = %q/%v", approved.Outcome, approved.Idempotent)
	}
	if approved.Action.State != string(StateExecuted) || approved.Action.DecidedBy != "alice" {
		t.Errorf("approved action = %+v", approved.Action)
	}
	if approved.Action.Execution == nil || !approved.Action.Execution.Simulated || len(approved.Action.Execution.Actions) != 2 {
		t.Errorf("execution = %+v", approved.Action.Execution)
	}
	if env.exec.calls.Load() != 1 {
		t.Errorf("executor calls = %d, want 1", env.exec.calls.Load())
	}

	// Second approve: idempotent no-op, no new execution.
	status, raw = env.request(t, "POST", "/actions/"+podID+"/approve", "")
	if status != http.StatusOK {
		t.Fatalf("second approve status = %d, body = %s", status, raw)
	}
	again := decodeBody[actionEnvelope](t, raw)
	if again.Outcome != OutcomeAlreadyExecuted || !again.Idempotent {
		t.Errorf("second approve outcome/idempotent = %q/%v", again.Outcome, again.Idempotent)
	}
	if env.exec.calls.Load() != 1 {
		t.Errorf("executor calls after second approve = %d, want 1", env.exec.calls.Load())
	}

	// The persisted record and audit trail show exactly one execution.
	status, raw = env.request(t, "GET", "/actions/"+podID, "")
	if status != http.StatusOK {
		t.Fatalf("GET after approve status = %d", status)
	}
	stored := decodeBody[ActionRecord](t, raw)
	if stored.State != string(StateExecuted) || stored.ExecutedAt == nil {
		t.Errorf("stored after approve = state:%q executed_at:%v", stored.State, stored.ExecutedAt)
	}

	status, raw = env.request(t, "GET", "/audit?action_id="+podID, "")
	if status != http.StatusOK {
		t.Fatalf("GET audit status = %d, body = %s", status, raw)
	}
	auditList := decodeBody[auditEnvelope](t, raw)
	if got, want := auditNames(auditList.Events), []string{audit.EventExecuted, audit.EventApproved, audit.EventPendingApproval, audit.EventProposed}; !equalStrings(got, want) {
		t.Errorf("audit events = %v, want %v (newest first)", got, want)
	}
	if auditList.Events[1].Actor != "alice" || auditList.Events[1].Detail["note"] != "looks right" {
		t.Errorf("approved audit = %+v", auditList.Events[1])
	}

	// 404 / 400 / 409 error mapping.
	status, raw = env.request(t, "POST", "/actions/nope/approve", "")
	if status != http.StatusNotFound {
		t.Errorf("approve missing status = %d, want 404; body = %s", status, raw)
	}
	status, raw = env.request(t, "POST", "/actions/"+podID+"/approve", `{"approver":`)
	if status != http.StatusBadRequest {
		t.Errorf("approve malformed body status = %d, want 400; body = %s", status, raw)
	}
	status, raw = env.request(t, "POST", "/actions/"+podID+"/approve", `{"approver":"`+strings.Repeat("x", maxDecisionBodyBytes+10)+`"}`)
	if status != http.StatusBadRequest {
		t.Errorf("approve oversized body status = %d, want 400; body = %s", status, raw)
	}

	// A rejected action cannot be approved.
	rejectID := "7bcf8e22-d453-5384-b27c-28846ed7b634"
	env.ingestFixture("action_reject_candidate.json", 1, 8)
	if status, raw = env.request(t, "POST", "/actions/"+rejectID+"/reject", `{"approver":"bob","reason":"no"}`); status != http.StatusOK {
		t.Fatalf("reject status = %d, body = %s", status, raw)
	}
	status, raw = env.request(t, "POST", "/actions/"+rejectID+"/approve", "")
	if status != http.StatusConflict {
		t.Fatalf("approve rejected status = %d, want 409; body = %s", status, raw)
	}
	conflict := decodeBody[errorEnvelope](t, raw)
	if conflict.Error != "conflict" || !strings.Contains(conflict.Message, "rejected") {
		t.Errorf("409 body = %+v", conflict)
	}
}

func TestHTTPRejectFlow(t *testing.T) {
	env := newHTTPEnv(t, false)
	rejectID := "7bcf8e22-d453-5384-b27c-28846ed7b634"
	env.ingestFixture("action_reject_candidate.json", 2, 3)

	status, raw := env.request(t, "POST", "/actions/"+rejectID+"/reject", `{"approver":"bob","reason":"no change window"}`)
	if status != http.StatusOK {
		t.Fatalf("POST reject status = %d, body = %s", status, raw)
	}
	rejected := decodeBody[actionEnvelope](t, raw)
	if rejected.Outcome != OutcomeRejected || rejected.Idempotent {
		t.Errorf("reject outcome/idempotent = %q/%v", rejected.Outcome, rejected.Idempotent)
	}
	if rejected.Action.State != string(StateRejected) || rejected.Action.RejectReason != "no change window" || rejected.Action.DecidedBy != "bob" {
		t.Errorf("rejected action = %+v", rejected.Action)
	}
	if env.exec.calls.Load() != 0 {
		t.Errorf("executor calls = %d, want 0 (rejection must not execute)", env.exec.calls.Load())
	}

	// Second reject is idempotent.
	status, raw = env.request(t, "POST", "/actions/"+rejectID+"/reject", `{"approver":"carol","reason":"again"}`)
	if status != http.StatusOK {
		t.Fatalf("second reject status = %d, body = %s", status, raw)
	}
	again := decodeBody[actionEnvelope](t, raw)
	if again.Outcome != OutcomeAlreadyRejected || !again.Idempotent {
		t.Errorf("second reject outcome/idempotent = %q/%v", again.Outcome, again.Idempotent)
	}
	if again.Action.RejectReason != "no change window" || again.Action.DecidedBy != "bob" {
		t.Errorf("second reject overwrote the decision: %+v", again.Action)
	}

	// "note" is accepted as an alias for "reason", and an already executed
	// action cannot be rejected.
	podID := "937a9058-e076-588e-8e65-27d72ef3dc7e"
	env.ingestFixture("action_pod_pending.json", 2, 4)
	if status, raw = env.request(t, "POST", "/actions/"+podID+"/approve", `{"approver":"alice"}`); status != http.StatusOK {
		t.Fatalf("approve status = %d, body = %s", status, raw)
	}
	status, raw = env.request(t, "POST", "/actions/"+podID+"/reject", `{"approver":"bob","note":"too late"}`)
	if status != http.StatusConflict {
		t.Fatalf("reject executed status = %d, want 409; body = %s", status, raw)
	}
	if env.exec.calls.Load() != 1 {
		t.Errorf("executor calls = %d, want 1", env.exec.calls.Load())
	}

	status, raw = env.request(t, "POST", "/actions/unknown/reject", "")
	if status != http.StatusNotFound {
		t.Errorf("reject unknown status = %d, want 404; body = %s", status, raw)
	}
	status, raw = env.request(t, "POST", "/actions/"+rejectID+"/reject", `not json`)
	if status != http.StatusBadRequest {
		t.Errorf("reject malformed body status = %d, want 400; body = %s", status, raw)
	}
}

func TestHTTPAuditListing(t *testing.T) {
	env := newHTTPEnv(t, false)
	podID := "937a9058-e076-588e-8e65-27d72ef3dc7e"
	rejectID := "7bcf8e22-d453-5384-b27c-28846ed7b634"
	env.ingestFixture("action_pod_pending.json", 0, 1)
	env.ingestFixture("action_reject_candidate.json", 0, 2)
	if _, err := env.svc.Approve(context.Background(), podID, "alice", "ok"); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	if _, err := env.svc.Reject(context.Background(), rejectID, "bob", "no"); err != nil {
		t.Fatalf("Reject: %v", err)
	}

	status, raw := env.request(t, "GET", "/audit", "")
	if status != http.StatusOK {
		t.Fatalf("GET /audit status = %d, body = %s", status, raw)
	}
	all := decodeBody[auditEnvelope](t, raw)
	if all.Count != 7 || len(all.Events) != 7 || all.Limit != DefaultAuditLimit {
		t.Fatalf("audit = count:%d len:%d limit:%d, want 7/7/%d", all.Count, len(all.Events), all.Limit, DefaultAuditLimit)
	}
	for i := 1; i < len(all.Events); i++ {
		if all.Events[i-1].ID <= all.Events[i].ID {
			t.Errorf("audit not newest-first at %d: %d then %d", i, all.Events[i-1].ID, all.Events[i].ID)
		}
	}

	status, raw = env.request(t, "GET", "/audit?limit=2", "")
	if status != http.StatusOK {
		t.Fatalf("GET /audit?limit=2 status = %d", status)
	}
	limited := decodeBody[auditEnvelope](t, raw)
	if limited.Count != 2 || limited.Limit != 2 || limited.Events[0].ID != all.Events[0].ID {
		t.Errorf("limited audit = count:%d limit:%d first=%d, want 2/2/%d", limited.Count, limited.Limit, limited.Events[0].ID, all.Events[0].ID)
	}

	status, raw = env.request(t, "GET", "/audit?action_id="+podID, "")
	if status != http.StatusOK {
		t.Fatalf("GET /audit?action_id status = %d", status)
	}
	byAction := decodeBody[auditEnvelope](t, raw)
	if got, want := auditNames(byAction.Events), []string{audit.EventExecuted, audit.EventApproved, audit.EventPendingApproval, audit.EventProposed}; !equalStrings(got, want) {
		t.Errorf("by-action audit = %v, want %v", got, want)
	}

	status, raw = env.request(t, "GET", "/audit?event=rejected", "")
	if status != http.StatusOK {
		t.Fatalf("GET /audit?event status = %d", status)
	}
	byEvent := decodeBody[auditEnvelope](t, raw)
	if byEvent.Count != 1 || byEvent.Events[0].ActionID != rejectID || byEvent.Events[0].Actor != "bob" {
		t.Errorf("by-event audit = %+v", byEvent.Events)
	}

	status, raw = env.request(t, "GET", "/audit?limit=9999", "")
	if status != http.StatusOK {
		t.Fatalf("GET /audit?limit=9999 status = %d", status)
	}
	if clamped := decodeBody[auditEnvelope](t, raw); clamped.Limit != MaxAuditLimit {
		t.Errorf("audit limit=9999 => %d, want %d", clamped.Limit, MaxAuditLimit)
	}

	for _, query := range []string{"event=nope", "limit=abc", "limit=0"} {
		status, raw = env.request(t, "GET", "/audit?"+query, "")
		if status != http.StatusBadRequest {
			t.Errorf("GET /audit?%s status = %d, want 400; body = %s", query, status, raw)
		}
		if body := decodeBody[errorEnvelope](t, raw); body.Error != "bad_request" {
			t.Errorf("GET /audit?%s error body = %+v", query, body)
		}
	}
}

func TestHTTPMethodNotAllowed(t *testing.T) {
	env := newHTTPEnv(t, false)
	status, _ := env.request(t, "GET", "/actions/some-id/approve", "")
	if status != http.StatusMethodNotAllowed {
		t.Errorf("GET /actions/{id}/approve status = %d, want 405", status)
	}
	status, _ = env.request(t, "DELETE", "/actions/some-id", "")
	if status != http.StatusMethodNotAllowed {
		t.Errorf("DELETE /actions/{id} status = %d, want 405", status)
	}
}

func TestDecisionRequestEffectiveNote(t *testing.T) {
	cases := []struct {
		req  decisionRequest
		want string
	}{
		{decisionRequest{Note: "note"}, "note"},
		{decisionRequest{Reason: "reason"}, "reason"},
		{decisionRequest{Note: "  ", Reason: "reason"}, "reason"},
		{decisionRequest{Note: "note", Reason: "reason"}, "note"},
		{decisionRequest{}, ""},
	}
	for _, tc := range cases {
		if got := tc.req.effectiveNote(); got != tc.want {
			t.Errorf("effectiveNote(%+v) = %q, want %q", tc.req, got, tc.want)
		}
	}
}

func TestNormalizeActor(t *testing.T) {
	if got := normalizeActor("", audit.ActorAPI); got != audit.ActorAPI {
		t.Errorf("normalizeActor empty = %q", got)
	}
	if got := normalizeActor("  alice  ", audit.ActorAPI); got != "alice" {
		t.Errorf("normalizeActor trim = %q", got)
	}
	long := strings.Repeat("x", 200)
	if got := normalizeActor(long, audit.ActorAPI); len([]rune(got)) != 120 {
		t.Errorf("normalizeActor long = %d runes, want 120", len([]rune(got)))
	}
}
