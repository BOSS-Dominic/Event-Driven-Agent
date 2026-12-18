package executor

import (
	"bytes"
	"context"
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

// API is the executor's HTTP interface.
//
// There is NO authentication or authorization: the API is intended for local
// operation (host or the Compose network) only. Do not expose it publicly.
// See docs/executor.md ("Auth / local assumptions").
type API struct {
	svc    *Service
	logger *slog.Logger
	mux    *http.ServeMux
}

// NewAPI builds the HTTP handler for svc.
func NewAPI(svc *Service, logger *slog.Logger) *API {
	if logger == nil {
		logger = slog.Default()
	}
	a := &API{svc: svc, logger: logger}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", a.handleHealthz)
	mux.HandleFunc("GET /actions", a.handleListActions)
	mux.HandleFunc("GET /actions/{id}", a.handleGetAction)
	mux.HandleFunc("POST /actions/{id}/approve", a.handleApprove)
	mux.HandleFunc("POST /actions/{id}/reject", a.handleReject)
	mux.HandleFunc("GET /audit", a.handleAudit)
	a.mux = mux
	return a
}

// Handler returns the http.Handler serving every executor route.
func (a *API) Handler() http.Handler { return a.mux }

func (a *API) handleHealthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := a.svc.Health(ctx); err != nil {
		a.logger.Error("health check failed", "error", err)
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"status":       "degraded",
			"database":     "unavailable",
			"auto_approve": a.svc.AutoApprove(),
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":       "ok",
		"database":     "ok",
		"auto_approve": a.svc.AutoApprove(),
	})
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
