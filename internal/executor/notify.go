package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Notification event names. The executor notifies on the three lifecycle
// moments an operator cares about: an action waiting for approval, a verified
// execution, and a failed execution (including verification failure). Rejected
// actions are driven by an operator already and are not pushed.
const (
	NotificationPending  = "pending_approval"
	NotificationExecuted = "executed"
	NotificationFailed   = "failed"
)

// NotificationOperation is one structured operation summarised in a
// notification.
type NotificationOperation struct {
	Operation  string         `json:"operation"`
	Namespace  string         `json:"namespace,omitempty"`
	Deployment string         `json:"deployment,omitempty"`
	Params     map[string]any `json:"params,omitempty"`
}

// Notification is the lifecycle event delivered to a Notifier.
type Notification struct {
	Event          string                  `json:"event"`
	ActionID       string                  `json:"action_id"`
	IncidentID     string                  `json:"incident_id"`
	State          string                  `json:"state"`
	ExecutionMode  string                  `json:"execution_mode,omitempty"`
	RootCause      string                  `json:"root_cause,omitempty"`
	Summary        string                  `json:"summary,omitempty"`
	Operations     []NotificationOperation `json:"operations,omitempty"`
	Verification   *VerificationResult     `json:"verification,omitempty"`
	FailureReason  string                  `json:"failure_reason,omitempty"`
	RollbackNeeded bool                    `json:"rollback_needed,omitempty"`
}

// Notifier delivers lifecycle notifications. Implementations must be
// best-effort: a delivery failure is logged by the service and never changes
// the action state or the approval response.
type Notifier interface {
	Notify(ctx context.Context, n Notification) error
}

// WebhookNotifier POSTs a Slack-compatible JSON body ({"text": "...", ...}
// plus structured fields) to a configured webhook URL. Delivery is bounded by
// Timeout and never blocks the approval transaction (it is called after the
// state transaction commits). The webhook URL is treated as a secret: it is
// never logged, and transport errors are reported without the URL.
type WebhookNotifier struct {
	url     string
	client  *http.Client
	timeout time.Duration
	logger  *slog.Logger
	now     func() time.Time
}

// DefaultNotifyTimeout bounds one webhook POST.
const DefaultNotifyTimeout = 5 * time.Second

// NewWebhookNotifier validates and builds the webhook notifier. The URL must be
// an absolute http(s) URL.
func NewWebhookNotifier(rawURL string, timeout time.Duration, logger *slog.Logger) (*WebhookNotifier, error) {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return nil, fmt.Errorf("notify webhook URL is empty")
	}
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("invalid notify webhook URL: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("invalid notify webhook URL scheme %q (want http or https)", parsed.Scheme)
	}
	if parsed.Host == "" {
		return nil, fmt.Errorf("invalid notify webhook URL: missing host")
	}
	if timeout <= 0 {
		timeout = DefaultNotifyTimeout
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &WebhookNotifier{
		url:     rawURL,
		client:  &http.Client{Timeout: timeout},
		timeout: timeout,
		logger:  logger,
		now:     time.Now,
	}, nil
}

// Notify implements Notifier. It sends {"text": "...", "event": ..., ...} and
// treats any 2xx response as delivery. The request uses a context detached from
// caller cancellation (bounded by Timeout) so a disconnected HTTP client does
// not silently drop the notification after the state was already committed.
func (w *WebhookNotifier) Notify(ctx context.Context, n Notification) error {
	payload := map[string]any{
		"text":            notificationText(n),
		"event":           n.Event,
		"action_id":       n.ActionID,
		"incident_id":     n.IncidentID,
		"state":           n.State,
		"execution_mode":  n.ExecutionMode,
		"root_cause":      n.RootCause,
		"summary":         n.Summary,
		"operations":      n.Operations,
		"verification":    n.Verification,
		"failure_reason":  n.FailureReason,
		"rollback_needed": n.RollbackNeeded,
		"source":          "edap-executor",
		"sent_at":         w.now().UTC().Format(time.RFC3339Nano),
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode notification: %w", err)
	}

	reqCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, w.url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build notification request: transport error")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "edap-executor/1.0")

	resp, err := w.client.Do(req)
	if err != nil {
		// Deliberately do not include err: it embeds the webhook URL, which is
		// treated as a secret.
		return fmt.Errorf("notification webhook request failed (transport error; URL redacted)")
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("notification webhook returned HTTP %d", resp.StatusCode)
	}
	return nil
}

// notificationText builds the Slack-friendly one-line summary. It contains no
// secrets: only action/incident ids, target, operation/params, verification
// outcome and failure/root-cause text.
func notificationText(n Notification) string {
	var b strings.Builder
	b.WriteString("[EDAP executor] ")
	b.WriteString(n.Event)
	b.WriteString(": action ")
	b.WriteString(n.ActionID)
	if n.IncidentID != "" {
		b.WriteString(" (incident ")
		b.WriteString(n.IncidentID)
		b.WriteString(")")
	}
	if n.ExecutionMode != "" {
		b.WriteString(" [")
		b.WriteString(n.ExecutionMode)
		b.WriteString("]")
	}
	if len(n.Operations) > 0 {
		b.WriteString(" — ")
		for i, op := range n.Operations {
			if i > 0 {
				b.WriteString("; ")
			}
			b.WriteString(op.Operation)
			if op.Namespace != "" || op.Deployment != "" {
				b.WriteString(" ")
				b.WriteString(op.Namespace)
				b.WriteString("/")
				b.WriteString(op.Deployment)
			}
			if len(op.Params) > 0 {
				if encoded, err := json.Marshal(op.Params); err == nil {
					b.WriteString(" ")
					b.WriteString(string(encoded))
				}
			}
		}
	}
	switch n.Event {
	case NotificationFailed:
		if n.FailureReason != "" {
			b.WriteString(" — FAILED: ")
			b.WriteString(n.FailureReason)
		}
		if n.RollbackNeeded {
			b.WriteString(" — ROLLBACK NEEDED")
		}
	case NotificationExecuted:
		if n.Verification != nil {
			if n.Verification.Verified {
				b.WriteString(" — verification=verified")
			} else {
				b.WriteString(" — verification=FAILED")
			}
		}
		if n.Summary != "" {
			b.WriteString(" — ")
			b.WriteString(n.Summary)
		}
	case NotificationPending:
		if n.RootCause != "" {
			b.WriteString(" — root cause: ")
			b.WriteString(n.RootCause)
		}
		b.WriteString(" — approval required")
	}
	return b.String()
}

// buildNotification assembles the lifecycle notification for rec.
func (s *Service) buildNotification(event string, rec ActionRecord) Notification {
	n := Notification{
		Event:         event,
		ActionID:      rec.ActionID,
		IncidentID:    rec.IncidentID,
		State:         rec.State,
		ExecutionMode: rec.ExecutionMode,
		FailureReason: rec.FailureReason,
	}
	if n.ExecutionMode == "" {
		n.ExecutionMode = s.executionMode()
	}
	if rec.Execution != nil {
		n.Summary = rec.Execution.Summary
		n.Verification = rec.Execution.Verification
	}
	if rec.Verification != nil {
		n.Verification = rec.Verification
	}
	if n.Verification != nil {
		n.RollbackNeeded = n.Verification.RollbackNeeded
	}
	for _, p := range rec.ProposedActions {
		if !p.Structured() {
			continue
		}
		n.Operations = append(n.Operations, NotificationOperation{
			Operation:  p.Operation,
			Namespace:  p.Namespace,
			Deployment: p.Deployment,
			Params:     p.ParamsMap(),
		})
	}
	// Root cause comes from the stored action message (best effort).
	if len(rec.Message) > 0 {
		var msg ActionMessage
		if err := json.Unmarshal(rec.Message, &msg); err == nil && msg.Diagnosis != nil {
			n.RootCause = msg.Diagnosis.RootCause
		}
	}
	return n
}

// notifyLifecycle sends the pending/executed/failed webhook after a state
// transaction committed. It is best-effort: a failure is logged and never
// propagates to the caller or changes the committed state.
func (s *Service) notifyLifecycle(ctx context.Context, rec ActionRecord) {
	if s.notifier == nil {
		return
	}
	var event string
	switch State(rec.State) {
	case StatePendingApproval:
		event = NotificationPending
	case StateExecuted:
		event = NotificationExecuted
	case StateFailed:
		event = NotificationFailed
	default:
		return
	}
	n := s.buildNotification(event, rec)
	if err := s.notifier.Notify(ctx, n); err != nil {
		s.logger.Warn("lifecycle notification not delivered",
			"action_id", rec.ActionID, "incident_id", rec.IncidentID, "event", event, "error", err)
		return
	}
	s.logger.Info("lifecycle notification delivered",
		"action_id", rec.ActionID, "incident_id", rec.IncidentID, "event", event)
}
