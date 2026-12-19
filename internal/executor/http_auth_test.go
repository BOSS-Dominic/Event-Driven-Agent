package executor

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const testAPIToken = "test-api-token-7f3c9a"

type authHTTPEnv struct {
	*kubeServiceEnv
	srv *httptest.Server
}

// newAuthHTTPEnv wires a token-protected HTTP API over the real OPA policy and
// the fake Kubernetes backend.
func newAuthHTTPEnv(t *testing.T, token string) *authHTTPEnv {
	t.Helper()
	env := newKubeServiceEnv(t, false, 0, nil)
	api := NewAPIWithConfig(env.svc, APIConfig{Token: token}, discardLogger())
	srv := httptest.NewServer(api.Handler())
	t.Cleanup(srv.Close)
	return &authHTTPEnv{kubeServiceEnv: env, srv: srv}
}

// httpDo performs one HTTP call with optional bearer token and body. It returns
// the status, raw body, and the WWW-Authenticate header.
func (h *authHTTPEnv) httpDo(t *testing.T, method, path, token, body string) (int, []byte, string) {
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
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := h.srv.Client().Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s %s: %v", method, path, err)
	}
	return resp.StatusCode, raw, resp.Header.Get("WWW-Authenticate")
}

// TestHTTPAuthDisabledByDefault locks in the local, no-auth default: without
// EXECUTOR_API_TOKEN the console and API are reachable (documented local-only
// assumption), and healthz reports auth_enabled=false.
func TestHTTPAuthDisabledByDefault(t *testing.T) {
	env := newKubeServiceEnv(t, false, 0, nil)
	srv := httptest.NewServer(NewAPI(env.svc, discardLogger()).Handler())
	defer srv.Close()

	for _, path := range []string{"/ui", "/actions", "/audit", "/healthz"} {
		resp, err := srv.Client().Get(srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("GET %s without token = %d, want 200 (auth disabled by default): %s", path, resp.StatusCode, raw)
		}
		if path == "/healthz" && !strings.Contains(string(raw), `"auth_enabled":false`) {
			t.Errorf("healthz = %s, want auth_enabled=false", raw)
		}
	}
}

func TestHTTPAuthMatrix(t *testing.T) {
	env := newAuthHTTPEnv(t, testAPIToken)
	seedPendingCPU(env.fake)
	env.ingest("auth-action", patchPendingCPU())
	const actionID = "auth-action"

	// /healthz stays open for probes and reports auth enabled + backend mode.
	status, raw, _ := env.httpDo(t, "GET", "/healthz", "", "")
	if status != http.StatusOK {
		t.Fatalf("GET /healthz = %d, want 200: %s", status, raw)
	}
	health := decodeBody[map[string]any](t, raw)
	if health["auth_enabled"] != true || health["execution_mode"] != ExecutionModeKubernetes || health["kubernetes"] != "ok" {
		t.Errorf("healthz = %v", health)
	}

	// /ui: 401 without token; 401 with a wrong query token; 200 HTML with the
	// valid query token (browser bootstrap); 200 with a valid bearer header.
	status, raw, wwwAuth := env.httpDo(t, "GET", "/ui", "", "")
	if status != http.StatusUnauthorized {
		t.Errorf("GET /ui without token = %d, want 401", status)
	}
	if !strings.Contains(string(raw), "Token required") || !strings.Contains(wwwAuth, "Bearer") {
		t.Errorf("GET /ui 401 body/header = %q / %q", raw, wwwAuth)
	}
	if strings.Contains(string(raw), testAPIToken) {
		t.Error("401 body leaks the configured token")
	}
	status, _, _ = env.httpDo(t, "GET", "/ui?token=wrong-token", "", "")
	if status != http.StatusUnauthorized {
		t.Errorf("GET /ui?token=wrong = %d, want 401", status)
	}
	status, raw, _ = env.httpDo(t, "GET", "/ui?token="+testAPIToken, "", "")
	if status != http.StatusOK {
		t.Errorf("GET /ui?token=<valid> = %d, want 200", status)
	}
	if !strings.Contains(string(raw), "EDAP remediation approval console") {
		t.Error("GET /ui did not return the console HTML")
	}
	if strings.Contains(string(raw), testAPIToken) {
		t.Error("console HTML embeds the API token (it must be read from the query/storage at runtime)")
	}

	// Read endpoints: 401 without/with a wrong bearer, 200 with the valid one.
	for _, path := range []string{"/actions", "/actions/" + actionID, "/audit"} {
		status, raw, _ = env.httpDo(t, "GET", path, "", "")
		if status != http.StatusUnauthorized {
			t.Errorf("GET %s without token = %d, want 401", path, status)
			continue
		}
		if errEnv := decodeBody[errorEnvelope](t, raw); errEnv.Error != "unauthorized" || errEnv.Message == "" {
			t.Errorf("GET %s 401 body = %+v", path, errEnv)
		}
		if strings.Contains(string(raw), testAPIToken) {
			t.Errorf("GET %s 401 body leaks the token", path)
		}
		status, _, _ = env.httpDo(t, "GET", path, "wrong-token", "")
		if status != http.StatusUnauthorized {
			t.Errorf("GET %s with wrong bearer = %d, want 401", path, status)
		}
		status, raw, _ = env.httpDo(t, "GET", path, testAPIToken, "")
		if status != http.StatusOK {
			t.Errorf("GET %s with valid bearer = %d, want 200: %s", path, status, raw)
		}
	}

	// Mutating endpoints: unauthorized attempts (no token / wrong token) are
	// rejected before touching the state machine, and write no audit row.
	for _, method := range []string{"POST"} {
		for _, path := range []string{"/actions/" + actionID + "/approve", "/actions/" + actionID + "/reject"} {
			status, raw, _ = env.httpDo(t, method, path, "", `{"approver":"mallory"}`)
			if status != http.StatusUnauthorized {
				t.Errorf("%s %s without token = %d, want 401", method, path, status)
			}
			status, _, _ = env.httpDo(t, method, path, "wrong-token", `{"approver":"mallory"}`)
			if status != http.StatusUnauthorized {
				t.Errorf("%s %s with wrong bearer = %d, want 401", method, path, status)
			}
		}
	}
	if env.fake.patchCalls != 0 {
		t.Fatalf("patchCalls = %d after unauthorized attempts, want 0", env.fake.patchCalls)
	}
	if got := len(env.auditEvents(actionID)); got != 2 {
		t.Errorf("audit rows after unauthorized attempts = %d, want 2 (proposed + pending only)", got)
	}
	status, raw, _ = env.httpDo(t, "GET", "/actions/"+actionID, testAPIToken, "")
	if status != http.StatusOK {
		t.Fatalf("GET action = %d: %s", status, raw)
	}
	if rec := decodeBody[ActionRecord](t, raw); rec.State != string(StatePendingApproval) {
		t.Errorf("state after unauthorized attempts = %q, want pending_approval", rec.State)
	}

	// Authorized approve works, executes for real and returns verification.
	status, raw, _ = env.httpDo(t, "POST", "/actions/"+actionID+"/approve", testAPIToken, `{"approver":"alice","note":"authorized"}`)
	if status != http.StatusOK {
		t.Fatalf("authorized approve = %d, want 200: %s", status, raw)
	}
	res := decodeBody[actionEnvelope](t, raw)
	if res.Outcome != OutcomeExecuted || res.Action.State != string(StateExecuted) {
		t.Errorf("authorized approve outcome/state = %q/%q", res.Outcome, res.Action.State)
	}
	if res.Action.Verification == nil || !res.Action.Verification.Verified {
		t.Errorf("authorized approve verification = %+v, want verified", res.Action.Verification)
	}
	if env.fake.patchCalls != 1 {
		t.Errorf("patchCalls = %d, want 1", env.fake.patchCalls)
	}
	// The verification is exposed on the list endpoint too (requirement: list
	// actions returns verification).
	status, raw, _ = env.httpDo(t, "GET", "/actions?state=executed", testAPIToken, "")
	if status != http.StatusOK {
		t.Fatalf("GET /actions?state=executed = %d: %s", status, raw)
	}
	list := decodeBody[listEnvelope](t, raw)
	if list.Count != 1 || len(list.Actions) != 1 || list.Actions[0].Verification == nil || !list.Actions[0].Verification.Verified {
		t.Errorf("list executed actions verification = %+v", list)
	}
	if list.Actions[0].ExecutionMode != ExecutionModeKubernetes {
		t.Errorf("list execution_mode = %q, want kubernetes", list.Actions[0].ExecutionMode)
	}
}

func TestHTTPPolicyDeniedReturns403AndKeepsPending(t *testing.T) {
	env := newAuthHTTPEnv(t, testAPIToken)
	seedPendingCPU(env.fake)
	// Scale to 5 is denied by OPA before any write.
	env.ingest("http-deny", scaleAction("pending-cpu", 5))

	status, raw, _ := env.httpDo(t, "POST", "/actions/http-deny/approve", testAPIToken, `{"approver":"alice"}`)
	if status != http.StatusForbidden {
		t.Fatalf("POST approve denied = %d, want 403: %s", status, raw)
	}
	denied := decodeBody[map[string]any](t, raw)
	if denied["error"] != "policy_denied" {
		t.Errorf("error = %v, want policy_denied", denied["error"])
	}
	if denied["state"] != string(StatePendingApproval) {
		t.Errorf("state = %v, want pending_approval", denied["state"])
	}
	if denied["policy"] != "edap.remediation" {
		t.Errorf("policy = %v", denied["policy"])
	}
	reasons, ok := denied["reasons"].([]any)
	if !ok || len(reasons) == 0 || !strings.Contains(reasons[0].(string), "exceeds the maximum of 3") {
		t.Errorf("reasons = %v, want the OPA replicas-cap reason", denied["reasons"])
	}
	if env.fake.patchCalls != 0 {
		t.Errorf("patchCalls = %d, want 0", env.fake.patchCalls)
	}

	// State is still pending; a policy_denied audit row exists; metrics count it.
	status, raw, _ = env.httpDo(t, "GET", "/actions/http-deny", testAPIToken, "")
	if status != http.StatusOK {
		t.Fatalf("GET action = %d: %s", status, raw)
	}
	if rec := decodeBody[ActionRecord](t, raw); rec.State != string(StatePendingApproval) {
		t.Errorf("state after 403 = %q, want pending_approval", rec.State)
	}
	status, raw, _ = env.httpDo(t, "GET", "/audit?event=policy_denied&action_id=http-deny", testAPIToken, "")
	if status != http.StatusOK {
		t.Fatalf("GET audit = %d: %s", status, raw)
	}
	auditList := decodeBody[auditEnvelope](t, raw)
	if auditList.Count != 1 || len(auditList.Events) != 1 || auditList.Events[0].Event != "policy_denied" {
		t.Fatalf("policy_denied audit = %+v, want 1 row", auditList)
	}
	if auditList.Events[0].Actor != "policy" {
		t.Errorf("policy_denied actor = %q, want policy", auditList.Events[0].Actor)
	}
	if got := testutilFloat(env.metrics.PolicyDeniedTotal); got != 1 {
		t.Errorf("policy_denied_total = %v, want 1", got)
	}

	// Rejecting the denied action still works through the API.
	status, raw, _ = env.httpDo(t, "POST", "/actions/http-deny/reject", testAPIToken, `{"approver":"bob","reason":"policy denied"}`)
	if status != http.StatusOK {
		t.Fatalf("POST reject after denial = %d: %s", status, raw)
	}
	rej := decodeBody[actionEnvelope](t, raw)
	if rej.Outcome != OutcomeRejected || rej.Action.State != string(StateRejected) {
		t.Errorf("reject = %+v, want rejected", rej)
	}
}

func TestHTTPHealthzReportsKubernetesBackend(t *testing.T) {
	env := newAuthHTTPEnv(t, testAPIToken)
	status, raw, _ := env.httpDo(t, "GET", "/healthz", "", "")
	if status != http.StatusOK {
		t.Fatalf("healthz = %d: %s", status, raw)
	}
	health := decodeBody[map[string]any](t, raw)
	if health["execution_mode"] != ExecutionModeKubernetes || health["kubernetes"] != "ok" || health["database"] != "ok" {
		t.Errorf("healthz = %v", health)
	}

	// When the Kubernetes API is unreachable, healthz degrades (503) while the
	// database stays ok; the internal error is not leaked.
	env.fake.healthErr = context.DeadlineExceeded
	status, raw, _ = env.httpDo(t, "GET", "/healthz", "", "")
	if status != http.StatusServiceUnavailable {
		t.Fatalf("degraded healthz = %d, want 503: %s", status, raw)
	}
	health = decodeBody[map[string]any](t, raw)
	if health["status"] != "degraded" || health["database"] != "ok" || health["kubernetes"] != "unavailable" {
		t.Errorf("degraded healthz = %v", health)
	}
	if strings.Contains(string(raw), "context deadline exceeded") {
		t.Errorf("degraded healthz leaked the internal error: %s", raw)
	}
}

func TestUIHTMLIsEmbeddedConsole(t *testing.T) {
	raw, err := uiHTMLBytes()
	if err != nil {
		t.Fatalf("ui asset: %v", err)
	}
	html := string(raw)
	for _, want := range []string{
		"EDAP remediation approval console",
		"pending_approval",
		"/actions?state=pending_approval",
		"/audit?limit=",
		"/approve",
		"/reject",
		"verification",
		"Authorization",
		"Bearer ",
		"root_cause",
		"evidence",
		"params",
		"rollback needed",
		"policy_denied",
	} {
		if !strings.Contains(html, want) {
			t.Errorf("console HTML missing %q", want)
		}
	}
	// Local-only, self-contained: no external scripts/styles/assets.
	for _, banned := range []string{"<script src=", "<link rel=\"stylesheet\"", "https://", "http://"} {
		if strings.Contains(html, banned) {
			t.Errorf("console HTML must not reference external assets (%q)", banned)
		}
	}
	// It must not hard-code a token; the operator supplies it at runtime.
	if strings.Contains(html, testAPIToken) {
		t.Error("console HTML contains a token")
	}
}

// uiHTMLBytes is a tiny indirection so the test can read the embedded asset
// without exporting the variable outside the package.
func uiHTMLBytes() ([]byte, error) {
	return approvalConsoleHTML, nil
}

func TestHTTPAuthTokenNotAcceptedAsQueryOnAPI(t *testing.T) {
	// The ?token= bootstrap convenience applies ONLY to GET /ui; data APIs and
	// mutations require the Authorization header (so tokens do not end up in
	// API URLs / access logs).
	env := newAuthHTTPEnv(t, testAPIToken)
	seedPendingCPU(env.fake)
	env.ingest("auth-query", patchPendingCPU())

	status, _, _ := env.httpDo(t, "GET", "/actions?token="+testAPIToken, "", "")
	if status != http.StatusUnauthorized {
		t.Errorf("GET /actions?token=<valid> = %d, want 401 (query token only allowed on /ui)", status)
	}
	status, _, _ = env.httpDo(t, "POST", "/actions/auth-query/approve?token="+testAPIToken, "", `{"approver":"alice"}`)
	if status != http.StatusUnauthorized {
		t.Errorf("POST approve?token=<valid> = %d, want 401", status)
	}
	if env.fake.patchCalls != 0 {
		t.Errorf("patchCalls = %d, want 0", env.fake.patchCalls)
	}
}
