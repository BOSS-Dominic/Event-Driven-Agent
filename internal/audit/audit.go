// Package audit defines the executor's audit-event vocabulary and record
// shape.
//
// Audit records are written in the same transaction as the action-state
// change they describe (see internal/executor), so the trail can never claim a
// transition that was not persisted, or miss one that was.
package audit

import "time"

// Event names. Every state transition is recorded under the name of the state
// it enters; duplicate_delivery records a redelivered action_id that caused no
// state change, and policy_denied records an OPA policy denial that blocked an
// execution attempt without changing the action state (it stays
// pending_approval so an operator can still reject it).
const (
	EventProposed          = "proposed"
	EventPendingApproval   = "pending_approval"
	EventApproved          = "approved"
	EventRejected          = "rejected"
	EventExecuted          = "executed"
	EventFailed            = "failed"
	EventDuplicateDelivery = "duplicate_delivery"
	EventPolicyDenied      = "policy_denied"
)

// Actors for automated transitions. A human/API decision carries the approver
// name supplied in the request (or "api" when none was supplied).
const (
	ActorSystem      = "system"
	ActorPolicy      = "policy"
	ActorAutoApprove = "auto-approve"
	ActorAPI         = "api"
	ActorExecutor    = "executor"
)

// Events lists every audit event name in a stable order (used for validation,
// docs and tests).
var Events = []string{
	EventProposed,
	EventPendingApproval,
	EventApproved,
	EventRejected,
	EventExecuted,
	EventFailed,
	EventDuplicateDelivery,
	EventPolicyDenied,
}

// IsKnownEvent reports whether event is one of the recorded event names.
func IsKnownEvent(event string) bool {
	for _, e := range Events {
		if e == event {
			return true
		}
	}
	return false
}

// Event is one immutable audit record. ID and CreatedAt are assigned by the
// store when the event is appended.
type Event struct {
	ID         int64          `json:"id"`
	ActionID   string         `json:"action_id"`
	IncidentID string         `json:"incident_id,omitempty"`
	Event      string         `json:"event"`
	Actor      string         `json:"actor"`
	FromState  string         `json:"from_state,omitempty"`
	ToState    string         `json:"to_state,omitempty"`
	Detail     map[string]any `json:"detail,omitempty"`
	CreatedAt  time.Time      `json:"created_at"`
}

// Filter narrows an audit query. Zero values mean "no filter"; Limit <= 0
// means no limit at the store level (the service applies a default/maximum).
type Filter struct {
	ActionID string
	Event    string
	Limit    int
}
