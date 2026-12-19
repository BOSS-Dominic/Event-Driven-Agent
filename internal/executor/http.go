package executor

import (
	"bytes"
	"context"
	"crypto/subtle"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/audit"
)

// maxDecisionBodyBytes bounds an approve/reject request body. The body is
// optional; a small JSON object with approver/note/reason is all it carries.
const maxDecisionBodyBytes = 8 << 10

//go:embed ui.html
var approvalConsoleHTML []byte

// APIConfig configures optional HTTP API protections. The zero value keeps the
// historical local no-auth behaviour.
type APIConfig struct {
	// Token enables bearer authentication. When non-empty, every route except
	// GET /healthz requires "Authorization: Bearer <token>": the mutating
	// approve/reject endpoints, the read endpoints (/actions, /audit), and the
	// embedded console at GET /ui (which also accepts ?token= once so a browser
	// can bootstrap; the console then sends the bearer header on its fetches).
	// Empty Token means no authentication: intended for localhost/trusted
	// networks only, same as before.
	Token string
}

// API is the executor's HTTP interface.
//
// Without EXECUTOR_API_TOKEN there is NO authentication: the API is intended
// for local operation (host or the Compose network) only and must not be
// exposed publicly. Set EXECUTOR_API_TOKEN to require a bearer token (see
// APIConfig and docs/remediation.md).
type API struct {
	svc    *Service
	logger *slog.Logger
	mux    *http.ServeMux
	token  string
}

// NewAPI builds the HTTP handler for svc with authentication disabled (the
// historical local behaviour).
func NewAPI(svc *Service, logger *slog.Logger) *API {
	return NewAPIWithConfig(svc, APIConfig{}, logger)
}

// NewAPIWithConfig builds the HTTP handler for svc with optional bearer auth.
func NewAPIWithConfig(svc *Service, cfg APIConfig, logger *slog.Logger) *API {
	if logger == nil {
		logger = slog.Default()
	}
	a := &API{svc: svc, logger: logger, token: strings.TrimSpace(cfg.Token)}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", a.handleHealthz)
	mux.HandleFunc("GET /ui", a.handleUI)
	mux.HandleFunc("GET /actions", a.handleListActions)
	mux.HandleFunc("GET /actions/{id}", a.handleGetAction)
	mux.HandleFunc("POST /actions/{id}/approve", a.handleApprove)
	mux.HandleFunc("POST /actions/{id}/reject", a.handleReject)
	mux.HandleFunc("GET /audit", a.handleAudit)
	a.mux = mux
	return a
}

// Handler returns the http.Handler serving every executor route, wrapped in
// the optional bearer-auth middleware.
func (a *API) Handler() http.Handler {
	if a.token == "" {
		return a.mux
	}
	return a.requireBearer(a.mux)
}

// AuthEnabled reports whether bearer authentication is configured.
func (a *API) AuthEnabled() bool { return a.token != "" }

// requireBearer enforces EXECUTOR_API_TOKEN. /healthz stays open so kubelet
// probes work without credentials; /ui accepts ?token= once for browser
// bootstrap; everything else needs the Authorization header.
func (a *API) requireBearer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}
		if r.URL.Path == "/ui" && r.Method == http.MethodGet {
			if a.bearerValid(r) || a.queryTokenValid(r) {
				next.ServeHTTP(w, r)
				return
			}
			a.writeUnauthorized(w, r, true)
			return
		}
		if a.bearerValid(r) {
			next.ServeHTTP(w, r)
			return
		}
		a.writeUnauthorized(w, r, false)
	})
}

// bearerValid checks "Authorization: Bearer <token>" in constant time.
func (a *API) bearerValid(r *http.Request) bool {
	header := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(header) < len("Bearer ") || !strings.EqualFold(header[:len("Bearer ")], "Bearer ") {
		return false
	}
	supplied := strings.TrimSpace(header[len("Bearer "):])
	return constantTimeEqual(supplied, a.token)
}

// queryTokenValid accepts ?token= only for the console bootstrap route.
func (a *API) queryTokenValid(r *http.Request) bool {
	supplied := strings.TrimSpace(r.URL.Query().Get("token"))
	if supplied == "" {
		return false
	}
	return constantTimeEqual(supplied, a.token)
}

func constantTimeEqual(supplied, expected string) bool {
	if supplied == "" || expected == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(supplied), []byte(expected)) == 1
}

// writeUnauthorized returns 401 without leaking whether the token was close.
// The /ui route gets a minimal HTML hint (browser users) instead of JSON.
func (a *API) writeUnauthorized(w http.ResponseWriter, r *http.Request, html bool) {
	w.Header().Set("WWW-Authenticate", `Bearer realm="edap-executor"`)
	w.Header().Set("Cache-Control", "no-store")
	if html {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `<!doctype html><html><head><meta charset="utf-8"><title>EDAP approval console — token required</title></head><body style="font-family:system-ui,sans-serif;max-width:40rem;margin:3rem auto;line-height:1.5"><h1>Token required</h1><p>This executor has <code>EXECUTOR_API_TOKEN</code> set. Open the console as <code>/ui?token=&lt;token&gt;</code> (the token is stored locally and removed from the URL), or send <code>Authorization: Bearer &lt;token&gt;</code>.</p></body></html>`)
		return
	}
	writeJSON(w, http.StatusUnauthorized, map[string]string{
		"error":   "unauthorized",
		"message": "missing or invalid bearer token (set Authorization: Bearer <EXECUTOR_API_TOKEN>)",
	})
}

func (a *API) handleUI(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(approvalConsoleHTML)
}

func (a *API) handleHealthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	dbErr := a.svc.Health(ctx)
	backendErr := a.svc.BackendHealth(ctx)
	mode := a.svc.ExecutionMode()
	if dbErr != nil || backendErr != nil {
		if dbErr != nil {
			a.logger.Error("health check failed: database", "error", dbErr)
		}
		if backendErr != nil {
			a.logger.Error("health check failed: execution backend", "error", backendErr)
		}
		body := map[string]any{
			"status":         "degraded",
			"database":       healthStatus(dbErr),
			"auto_approve":   a.svc.AutoApprove(),
			"execution_mode": mode,
			"auth_enabled":   a.AuthEnabled(),
		}
		if mode == ExecutionModeKubernetes {
			body["kubernetes"] = healthStatus(backendErr)
		}
		writeJSON(w, http.StatusServiceUnavailable, body)
		return
	}
	body := map[string]any{
		"status":         "ok",
		"database":       "ok",
		"auto_approve":   a.svc.AutoApprove(),
		"execution_mode": mode,
		"auth_enabled":   a.AuthEnabled(),
	}
	if mode == ExecutionModeKubernetes {
		body["kubernetes"] = "ok"
	}
	writeJSON(w, http.StatusOK, body)
}

func healthStatus(err error) string {
	if err != nil {
		return "unavailable"
	}
	return "ok"
}

func (a *API) handleListActions(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, err := parseLimit(q.Get("limit"), DefaultActionsLimit, MaxActionsLimit)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	actions, err := a.svc.ListActions(r.Context(), q.Get("state"), limit)
	if err != nil {
		if errors.Is(err, ErrInvalidArgument) {
			writeError(w, http.StatusBadRequest, "bad_request", err.Error())
			return
		}
		a.logger.Error("list actions failed", "error", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "internal error; see executor logs")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"actions": actions,
		"count":   len(actions),
		"limit":   limit,
	})
}

func (a *API) handleGetAction(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	action, err := a.svc.GetAction(r.Context(), id)
	if err != nil {
		a.writeServiceError(w, r, id, "get action", err)
		return
	}
	writeJSON(w, http.StatusOK, action)
}

func (a *API) handleApprove(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	req, err := decodeDecision(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	result, err := a.svc.Approve(r.Context(), id, req.Approver, req.effectiveNote())
	if err != nil {
		// A policy denial is not an internal error: the audit row was
		// committed, the state is unchanged and the caller gets 403 with the
		// policy's reasons.
		if denied, ok := PolicyDenied(err); ok {
			state := result.Action.State
			if state == "" {
				state = string(StatePendingApproval)
			}
			a.logger.Warn("approve denied by remediation policy",
				"action_id", id, "policy", denied.Policy, "reasons", denied.Reasons, "state", state)
			writeJSON(w, http.StatusForbidden, map[string]any{
				"error":     "policy_denied",
				"message":   denied.Error(),
				"reasons":   denied.Reasons,
				"policy":    denied.Policy,
				"action_id": id,
				"state":     state,
			})
			return
		}
		a.writeServiceError(w, r, id, "approve action", err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (a *API) handleReject(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	req, err := decodeDecision(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	result, err := a.svc.Reject(r.Context(), id, req.Approver, req.effectiveNote())
	if err != nil {
		a.writeServiceError(w, r, id, "reject action", err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (a *API) handleAudit(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, err := parseLimit(q.Get("limit"), DefaultAuditLimit, MaxAuditLimit)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	events, err := a.svc.ListAudit(r.Context(), audit.Filter{
		ActionID: q.Get("action_id"),
		Event:    q.Get("event"),
		Limit:    limit,
	})
	if err != nil {
		if errors.Is(err, ErrInvalidArgument) {
			writeError(w, http.StatusBadRequest, "bad_request", err.Error())
			return
		}
		a.logger.Error("list audit failed", "error", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "internal error; see executor logs")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"events": events,
		"count":  len(events),
		"limit":  limit,
	})
}

// writeServiceError maps service errors to HTTP responses. ErrNotFound -> 404,
// ErrConflict -> 409, ErrInvalidArgument -> 400; anything else is a 500 whose
// detail stays in the logs.
func (a *API) writeServiceError(w http.ResponseWriter, r *http.Request, actionID, op string, err error) {
	switch {
	case errors.Is(err, ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("action %q not found", actionID))
	case errors.Is(err, ErrConflict):
		writeError(w, http.StatusConflict, "conflict", err.Error())
	case errors.Is(err, ErrInvalidArgument):
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
	default:
		a.logger.Error(op+" failed", "action_id", actionID, "path", r.URL.Path, "error", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "internal error; see executor logs")
	}
}

type decisionRequest struct {
	Approver string `json:"approver"`
	Note     string `json:"note"`
	Reason   string `json:"reason"`
}

// effectiveNote returns note, falling back to reason so "reason" works for
// reject as well as approve.
func (d decisionRequest) effectiveNote() string {
	if strings.TrimSpace(d.Note) != "" {
		return d.Note
	}
	return d.Reason
}

// decodeDecision reads the optional approve/reject body. An empty body is
// valid (the approver defaults to "api"); a non-empty body must be a JSON
// object. Unknown fields are ignored.
func decodeDecision(r *http.Request) (decisionRequest, error) {
	var req decisionRequest
	body, err := io.ReadAll(io.LimitReader(r.Body, maxDecisionBodyBytes+1))
	if err != nil {
		return req, errors.New("failed to read request body")
	}
	if int64(len(body)) > maxDecisionBodyBytes {
		return req, fmt.Errorf("request body exceeds %d bytes", maxDecisionBodyBytes)
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return req, nil
	}
	if err := json.Unmarshal(trimmed, &req); err != nil {
		return req, errors.New("request body must be a JSON object with optional approver, note and reason fields")
	}
	return req, nil
}

// parseLimit parses a ?limit= query parameter. Empty means def, values above
// max are clamped to max, and non-integers or values below 1 are rejected.
func parseLimit(raw string, def, max int) (int, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return def, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("limit must be an integer, got %q", raw)
	}
	if n < 1 {
		return 0, fmt.Errorf("limit must be >= 1, got %d", n)
	}
	if n > max {
		return max, nil
	}
	return n, nil
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]string{"error": code, "message": message})
}
