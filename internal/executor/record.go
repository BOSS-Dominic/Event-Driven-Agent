package executor

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/audit"
)

// Sentinel errors. HTTP handlers map ErrNotFound to 404 and ErrConflict to
// 409; every other error is a 5xx.
var (
	// ErrNotFound is returned when an action_id has no row.
	ErrNotFound = errors.New("action not found")
	// ErrConflict is returned when a decision is not allowed in the action's
	// current state (for example approving a rejected action).
	ErrConflict = errors.New("action state conflict")
	// ErrInvalidArgument is returned for invalid query parameters.
	ErrInvalidArgument = errors.New("invalid argument")
)

// Outcome values returned by approve/reject (DecisionResult.Outcome).
const (
	OutcomeExecuted        = "executed"
	OutcomeFailed          = "failed"
	OutcomeAlreadyExecuted = "already_executed"
	OutcomeAlreadyFailed   = "already_failed"
	OutcomeRejected        = "rejected"
	OutcomeAlreadyRejected = "already_rejected"
	// OutcomePolicyDenied means the OPA policy denied the execution. The HTTP
	// API maps it to 403 and the action stays in pending_approval.
	OutcomePolicyDenied = "policy_denied"
)

// List limits. The HTTP API clamps to the maximums.
const (
	DefaultActionsLimit = 50
	MaxActionsLimit     = 200
	DefaultAuditLimit   = 100
	MaxAuditLimit       = 500
)

// SourceRef points at the Kafka record that delivered the action.
type SourceRef struct {
	Topic     string `json:"topic,omitempty"`
	Partition int    `json:"partition"`
	Offset    int64  `json:"offset"`
}

// ActionRecord is the persisted state of one action_id plus its audit-relevant
// metadata. It is also the JSON shape returned by GET /actions/{id}.
//
// Message is the original action message exactly as consumed (JSON), so the
// API/audit trail never loses the diagnosis, evidence or agent metadata.
type ActionRecord struct {
	ActionID     string `json:"action_id"`
	IncidentID   string `json:"incident_id"`
	IncidentType string `json:"incident_type,omitempty"`
	Fingerprint  string `json:"fingerprint,omitempty"`

	State string `json:"state"`

	// RequiresApproval is the effective approval requirement: true when any
	// requires_approval flag in the message was true.
	RequiresApproval bool `json:"requires_approval"`
	// AutoApproved is true when the ingest policy approved the action without a
	// human API call (requires_approval=false or EXECUTOR_AUTO_APPROVE=true).
	AutoApproved bool `json:"auto_approved"`
	// ApprovalSource is one of api|policy|auto, or "" while the action is still
	// waiting for a human decision.
	ApprovalSource string `json:"approval_source,omitempty"`

	DecidedBy     string `json:"decided_by,omitempty"`
	DecisionNote  string `json:"decision_note,omitempty"`
	RejectReason  string `json:"reject_reason,omitempty"`
	FailureReason string `json:"failure_reason,omitempty"`

	// ProposedActions is the parsed diagnosis.actions list (also present inside
	// Message); it is the input to the executor.
	ProposedActions []ProposedAction `json:"proposed_actions"`
	// Execution is the execution result (simulated or Kubernetes); nil until
	// executed. For the Kubernetes backend it carries the verification result.
	Execution *ExecutionResult `json:"execution,omitempty"`
	// ExecutionMode is "simulated" or "kubernetes" once the action has been
	// executed; empty before execution (or for rows persisted before the field
	// existed). It is derived from Execution so no schema migration is needed.
	ExecutionMode string `json:"execution_mode,omitempty"`
	// Verification is the post-execution verification result. It is promoted
	// from Execution.Verification so GET /actions and GET /actions/{id} expose
	// `verification` at the top level; nil for simulated executions and for
	// actions that never ran.
	Verification *VerificationResult `json:"verification,omitempty"`
	// Message is the original action message as consumed.
	Message json.RawMessage `json:"message"`
	// Source identifies the Kafka record that first delivered the action.
	Source SourceRef `json:"source"`

	CreatedAt  time.Time  `json:"created_at"`
	UpdatedAt  time.Time  `json:"updated_at"`
	ApprovedAt *time.Time `json:"approved_at"`
	RejectedAt *time.Time `json:"rejected_at"`
	ExecutedAt *time.Time `json:"executed_at"`
	FailedAt   *time.Time `json:"failed_at"`
}

// ExecutionMode values reported on results, records and audit details.
const (
	ExecutionModeSimulated  = "simulated"
	ExecutionModeKubernetes = "kubernetes"
)

// ExecutionResult is the outcome of an execution (simulated or Kubernetes).
type ExecutionResult struct {
	Simulated bool `json:"simulated"`
	// ExecutionMode is "simulated" or "kubernetes"; redundant with Simulated
	// for the simulated backend but explicit for real executions and audit.
	ExecutionMode string `json:"execution_mode,omitempty"`
	Summary       string `json:"summary"`
	// Actions holds one step per proposed action: for the simulated backend a
	// description of what would have been done, for the Kubernetes backend the
	// actual operation and its verified result.
	Actions     []SimulatedStep `json:"actions"`
	StartedAt   time.Time       `json:"started_at"`
	CompletedAt time.Time       `json:"completed_at"`
	// Verification is set by the Kubernetes backend. A non-nil result with
	// Verified=false means the action must be treated as failed
	// (rollback-needed), never as executed.
	Verification *VerificationResult `json:"verification,omitempty"`
}

// VerificationResult is the post-execution check of the Kubernetes backend.
//
// Verified=true is only set after the Deployment reached the expected state
// within the bounded timeout (observedGeneration, updated/available replicas
// and, where relevant, Running+Ready pods matching the expected template or
// patched resources). On timeout Verified=false and RollbackNeeded=true; the
// service persists the action as `failed` with this verification attached so
// it is never silently reported as executed.
type VerificationResult struct {
	Verified       bool                `json:"verified"`
	RollbackNeeded bool                `json:"rollback_needed"`
	Summary        string              `json:"summary"`
	Checks         []VerificationCheck `json:"checks,omitempty"`
	DurationMs     int64               `json:"duration_ms"`
	VerifiedAt     *time.Time          `json:"verified_at,omitempty"`
}

// VerificationCheck is one pass/fail observation from verification.
type VerificationCheck struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Detail string `json:"detail,omitempty"`
}

// SimulatedStep records what the executor did (or, in simulation, would have
// done) for one proposed action. For the simulated backend nothing is sent to
// Kubernetes or any external system.
type SimulatedStep struct {
	Index  int    `json:"index"`
	Action string `json:"action"`
	Target string `json:"target,omitempty"`
	Reason string `json:"reason,omitempty"`
	Result string `json:"result"`

	// Structured operation details (Kubernetes backend; empty for text-only
	// suggestions and for the simulated backend's legacy descriptions).
	Operation  string `json:"operation,omitempty"`
	Namespace  string `json:"namespace,omitempty"`
	Deployment string `json:"deployment,omitempty"`
}

// RecordMeta identifies the Kafka record being handled.
type RecordMeta struct {
	Topic     string
	Partition int
	Offset    int64
	GroupID   string
}

// ListFilter narrows ListActions. An empty State means every state; Limit <= 0
// means no store-level limit (the service always applies one).
type ListFilter struct {
	State string
	Limit int
}

// StateTransition records one persisted state change. The service feeds these
// to Prometheus after the transaction commits.
type StateTransition struct {
	From string `json:"from"`
	To   string `json:"to"`
}

// IngestResult is returned by Service.Ingest.
type IngestResult struct {
	Action      ActionRecord      `json:"action"`
	Created     bool              `json:"created"`
	Duplicate   bool              `json:"duplicate"`
	Transitions []StateTransition `json:"-"`
}

// DecisionResult is returned by approve/reject.
type DecisionResult struct {
	Action      ActionRecord      `json:"action"`
	Outcome     string            `json:"outcome"`
	Idempotent  bool              `json:"idempotent"`
	Transitions []StateTransition `json:"-"`
	// ApprovalSource labels edap_executor_approvals_total when this call
	// recorded an approval/rejection transition.
	ApprovalSource string `json:"-"`
}

// Store is the durable action/audit persistence used by the executor. The
// Postgres implementation is the production store; MemoryStore is the
// in-memory fallback for unit tests. Both are exercised by the same state
// machine (Service), so the state machine is implemented exactly once.
type Store interface {
	// Ping checks that the store is reachable (used by GET /healthz).
	Ping(ctx context.Context) error
	// Close releases store resources.
	Close() error

	// WithTx runs fn in a transaction. If fn returns an error the transaction
	// rolls back. Inside fn, reading an existing action locks that row until
	// the transaction ends, which serializes concurrent ingest/approve/reject
	// operations for the same action_id.
	WithTx(ctx context.Context, fn func(tx Tx) error) error

	// GetAction returns the action row, or ErrNotFound.
	GetAction(ctx context.Context, actionID string) (ActionRecord, error)
	// ListActions returns actions newest-first (created_at DESC, action_id ASC).
	ListActions(ctx context.Context, filter ListFilter) ([]ActionRecord, error)
	// ListAudit returns audit events newest-first (id DESC).
	ListAudit(ctx context.Context, filter audit.Filter) ([]audit.Event, error)
	// CountByState returns the number of action rows per state.
	CountByState(ctx context.Context) (map[State]int64, error)
}

// Tx is the transactional view of action state used by the state machine.
type Tx interface {
	// GetAction returns the action row or ErrNotFound. An existing row is
	// locked for the remainder of the transaction.
	GetAction(ctx context.Context, actionID string) (ActionRecord, error)
	// InsertAction inserts a new row. created is false (with a nil error) when
	// action_id already exists; the existing row is left untouched.
	InsertAction(ctx context.Context, rec ActionRecord) (created bool, err error)
	// UpdateAction persists the mutable fields of an existing row (state,
	// decision/execution fields and timestamps). It returns ErrNotFound if the
	// row does not exist.
	UpdateAction(ctx context.Context, rec ActionRecord) error
	// AppendAudit appends audit events in order and assigns their IDs.
	AppendAudit(ctx context.Context, events ...audit.Event) error
}
