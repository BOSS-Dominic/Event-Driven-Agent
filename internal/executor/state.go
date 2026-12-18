package executor

// State is the lifecycle state of one action row.
//
// State machine (manual policy):
//
//	proposed -> pending_approval -> approved -> executed
//	                              \-> failed
//	                 \-> rejected
//
// The automated paths (requires_approval=false, or EXECUTOR_AUTO_APPROVE=true)
// go proposed -> approved -> executed (or failed) without waiting for a human;
// pending_approval only ever means "waiting for a human decision".
type State string

const (
	StateProposed        State = "proposed"
	StatePendingApproval State = "pending_approval"
	StateApproved        State = "approved"
	StateRejected        State = "rejected"
	StateExecuted        State = "executed"
	StateFailed          State = "failed"
)

// States lists every state in a stable order (metrics series, docs, tests).
var States = []State{
	StateProposed,
	StatePendingApproval,
	StateApproved,
	StateRejected,
	StateExecuted,
	StateFailed,
}

// Valid reports whether s is one of the state machine states.
func (s State) Valid() bool {
	for _, st := range States {
		if s == st {
			return true
		}
	}
	return false
}

// Terminal reports whether no further transition is possible from s.
func (s State) Terminal() bool {
	return s == StateRejected || s == StateExecuted || s == StateFailed
}

// allowedTransitions is the single source of truth for the state machine.
// "proposed -> approved" exists only for the automated ingest paths;
// "pending_approval -> approved/rejected" is the human decision; "approved ->
// executed/failed" is the (simulated) execution. "approved" is an in-flight
// state: the executor performs execution inside the same transaction that
// records the approval, so a committed row is normally already executed or
// failed. The approved -> executed/failed edge is kept so a row observed in
// "approved" can be completed at most once.
var allowedTransitions = map[State][]State{
	StateProposed:        {StatePendingApproval, StateApproved},
	StatePendingApproval: {StateApproved, StateRejected},
	StateApproved:        {StateExecuted, StateFailed},
	StateRejected:        nil,
	StateExecuted:        nil,
	StateFailed:          nil,
}

// CanTransition reports whether the state machine allows from -> to.
func CanTransition(from, to State) bool {
	for _, next := range allowedTransitions[from] {
		if next == to {
			return true
		}
	}
	return false
}

// Approval sources recorded on an action and used as the "source" label of
// edap_executor_approvals_total.
const (
	// ApprovalSourceAPI: a human approved/rejected through the HTTP API.
	ApprovalSourceAPI = "api"
	// ApprovalSourcePolicy: the message itself had effective
	// requires_approval=false, so the executor executed it without a human.
	ApprovalSourcePolicy = "policy"
	// ApprovalSourceAuto: EXECUTOR_AUTO_APPROVE=true approved every action
	// (automated-evaluation mode).
	ApprovalSourceAuto = "auto"
)
