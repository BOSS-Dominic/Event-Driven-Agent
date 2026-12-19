package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/audit"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/policy"
)

// ServiceConfig controls the approval policy, remediation policy gate,
// notifications and clock.
type ServiceConfig struct {
	// AutoApprove is the automated-evaluation mode (EXECUTOR_AUTO_APPROVE=true):
	// every ingested action is approved and executed immediately, including
	// actions with requires_approval=true. Default false keeps human approval
	// for requires_approval=true actions. For the Kubernetes backend the OPA
	// policy still gates the automated execution: a denied action is parked in
	// pending_approval instead of being applied.
	AutoApprove bool
	// Policy is the OPA remediation policy gate. It is required for the
	// Kubernetes backend (a missing evaluator fails closed: every execution is
	// refused with a policy_denied audit row) and is ignored by the simulated
	// backend, which never writes to Kubernetes.
	Policy *policy.Evaluator
	// Notifier receives pending/executed/failed lifecycle notifications after
	// the state transaction commits. nil disables notifications.
	Notifier Notifier
	// Now overrides the clock in tests; nil means time.Now.
	Now func() time.Time
}

// Service is the executor's domain layer. It owns the approval state machine,
// the execution, and the atomic write of state + audit through a Store. The
// same Service is used by the Kafka processor (ingest) and the HTTP API
// (approve/reject/read), so both paths apply identical rules.
type Service struct {
	store    Store
	exec     Executor
	metrics  *Metrics
	logger   *slog.Logger
	policy   ServiceConfig
	gate     *policy.Evaluator
	notifier Notifier
	now      func() time.Time
}

// NewService wires a Service. A nil Executor defaults to the simulated
// executor, a nil Metrics to a fresh registry, a nil logger to slog.Default().
func NewService(store Store, exec Executor, m *Metrics, cfg ServiceConfig, logger *slog.Logger) *Service {
	if exec == nil {
		exec = NewSimulatedExecutor()
	}
	if m == nil {
		m = NewMetrics()
	}
	if logger == nil {
		logger = slog.Default()
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &Service{
		store:    store,
		exec:     exec,
		metrics:  m,
		logger:   logger,
		policy:   cfg,
		gate:     cfg.Policy,
		notifier: cfg.Notifier,
		now:      now,
	}
}

// AutoApprove reports whether automated-evaluation mode is enabled.
func (s *Service) AutoApprove() bool { return s.policy.AutoApprove }

// ExecutionMode reports the configured backend mode ("simulated" or
// "kubernetes"), derived from the injected Executor.
func (s *Service) ExecutionMode() string { return s.executionMode() }

// executionMode derives the backend mode from the Executor implementation. An
// unknown Executor (test doubles) is treated as simulated so the conservative
// policy gate only applies to the explicitly opted-in Kubernetes backend.
func (s *Service) executionMode() string {
	if mode, ok := s.exec.(ExecutionModeReporter); ok {
		if m := strings.TrimSpace(mode.ExecutionMode()); m != "" {
			return m
		}
	}
	return ExecutionModeSimulated
}

// BackendHealth checks the executor's external dependency (the Kubernetes API
// for the real backend). Simulated execution has no external dependency, so it
// is always healthy.
func (s *Service) BackendHealth(ctx context.Context) error {
	if hc, ok := s.exec.(HealthChecker); ok {
		return hc.Health(ctx)
	}
	return nil
}

// approvalRoute applies the approval policy for an ingested action:
//
//   - EXECUTOR_AUTO_APPROVE=true: auto-approve everything (source "auto");
//   - otherwise, effective requires_approval=false: auto-approve (source
//     "policy");
//   - otherwise: wait for a human decision (no auto-approval).
func (s *Service) approvalRoute(msg ActionMessage) (auto bool, source string) {
	if s.policy.AutoApprove {
		return true, ApprovalSourceAuto
	}
	if !msg.EffectiveRequiresApproval() {
		return true, ApprovalSourcePolicy
	}
	return false, ""
}

// Ingest persists an action message at most once and applies the ingest policy.
//
// The first delivery inserts the action, records the proposed audit event, and
// either routes it to pending_approval or (auto policy) approves and simulates
// it, all in one transaction. Any later delivery of the same action_id is a
// duplicate: it writes a duplicate_delivery audit event, changes no state and
// never executes the action again. raw is the original message bytes (stored
// verbatim); when empty the message is re-marshalled.
func (s *Service) Ingest(ctx context.Context, msg ActionMessage, raw []byte, meta RecordMeta) (IngestResult, error) {
	if err := ctx.Err(); err != nil {
		return IngestResult{}, err
	}

	requiresApproval := msg.EffectiveRequiresApproval()
	auto, source := s.approvalRoute(msg)

	payload := raw
	if len(payload) == 0 {
		encoded, err := json.Marshal(msg)
		if err != nil {
			return IngestResult{}, fmt.Errorf("marshal action message: %w", err)
		}
		payload = encoded
	}
	payload = append([]byte(nil), payload...)

	now := s.now().UTC()
	rec := ActionRecord{
		ActionID:         msg.ActionID,
		IncidentID:       msg.IncidentID,
		IncidentType:     msg.IncidentType,
		Fingerprint:      msg.Fingerprint,
		State:            string(StateProposed),
		RequiresApproval: requiresApproval,
		ProposedActions:  msg.ProposedActions(),
		Message:          payload,
		Source: SourceRef{
			Topic:     meta.Topic,
			Partition: meta.Partition,
			Offset:    meta.Offset,
		},
		CreatedAt: now,
		UpdatedAt: now,
	}

	var (
		result       IngestResult
		policyDenied bool
	)
	err := s.store.WithTx(ctx, func(tx Tx) error {
		existing, err := tx.GetAction(ctx, rec.ActionID)
		switch {
		case err == nil:
			dup, derr := s.recordDuplicate(ctx, tx, existing, meta)
			if derr != nil {
				return derr
			}
			result = dup
			return nil
		case !errors.Is(err, ErrNotFound):
			return fmt.Errorf("look up action %s: %w", rec.ActionID, err)
		}

		created, err := tx.InsertAction(ctx, rec)
		if err != nil {
			return fmt.Errorf("insert action %s: %w", rec.ActionID, err)
		}
		if !created {
			// Another transaction inserted the same action_id between our lookup
			// and insert. Treat it as a duplicate of the winner.
			existing, err := tx.GetAction(ctx, rec.ActionID)
			if err != nil {
				return fmt.Errorf("re-read action %s after insert conflict: %w", rec.ActionID, err)
			}
			dup, derr := s.recordDuplicate(ctx, tx, existing, meta)
			if derr != nil {
				return derr
			}
			result = dup
			return nil
		}

		transitions := []StateTransition{{From: "", To: string(StateProposed)}}
		if err := tx.AppendAudit(ctx, audit.Event{
			ActionID:   rec.ActionID,
			IncidentID: rec.IncidentID,
			Event:      audit.EventProposed,
			Actor:      audit.ActorSystem,
			ToState:    string(StateProposed),
			Detail: map[string]any{
				"topic":             meta.Topic,
				"partition":         meta.Partition,
				"offset":            meta.Offset,
				"group":             meta.GroupID,
				"requires_approval": requiresApproval,
			},
			CreatedAt: now,
		}); err != nil {
			return fmt.Errorf("append proposed audit for action %s: %w", rec.ActionID, err)
		}

		if auto {
			// The OPA policy gates every real execution, including automated
			// approval. A denial never writes to Kubernetes; the action is
			// parked in pending_approval so an operator can reject it (a later
			// approve attempt is denied again).
			pc, perr := s.checkPolicy(ctx, rec)
			if perr != nil {
				return perr
			}
			if pc.isPolicyDenied() {
				policyDenied = true
				if err := s.appendPolicyDeniedAudit(ctx, tx, rec, StateProposed, StateProposed, pc); err != nil {
					return err
				}
				if err := s.transition(ctx, tx, &rec, StatePendingApproval, audit.ActorSystem, map[string]any{
					"requires_approval": true,
					"policy_denied":     true,
					"execution_mode":    ExecutionModeKubernetes,
					"note":              "automated execution denied by policy; awaiting human decision (approval will be denied again; reject to close)",
				}, &transitions); err != nil {
					return err
				}
				result = IngestResult{Action: rec, Created: true, Transitions: transitions}
				return nil
			}

			decider, note := audit.ActorAutoApprove, "EXECUTOR_AUTO_APPROVE=true"
			if source == ApprovalSourcePolicy {
				decider, note = audit.ActorPolicy, "effective requires_approval=false"
			}
			rec.AutoApproved = true
			rec.ApprovalSource = source
			rec.DecidedBy = decider
			rec.DecisionNote = note
			approvedDetail := map[string]any{
				"source": source,
				"note":   note,
			}
			if s.executionMode() == ExecutionModeKubernetes {
				approvedDetail["execution_mode"] = ExecutionModeKubernetes
				approvedDetail["policy"] = policyAuditDetail(pc)
			}
			if err := s.transition(ctx, tx, &rec, StateApproved, decider, approvedDetail, &transitions); err != nil {
				return err
			}
			// A cancelled context aborts and rolls back; an execution error is
			// persisted as the failed state.
			if err := s.execute(ctx, tx, &rec, &transitions, pc); err != nil {
				return err
			}
		} else {
			if err := s.transition(ctx, tx, &rec, StatePendingApproval, audit.ActorSystem, map[string]any{
				"requires_approval": true,
			}, &transitions); err != nil {
				return err
			}
		}

		result = IngestResult{Action: rec, Created: true, Transitions: transitions}
		return nil
	})
	if err != nil {
		return IngestResult{}, err
	}

	if result.Duplicate {
		s.metrics.DuplicatesTotal.Inc()
		s.logger.Info("duplicate action delivery ignored",
			"action_id", result.Action.ActionID, "state", result.Action.State,
			"topic", meta.Topic, "partition", meta.Partition, "offset", meta.Offset)
		return result, nil
	}

	s.observe(result.Transitions, source)
	if policyDenied {
		s.metrics.PolicyDeniedTotal.Inc()
		s.logger.Warn("action parked in pending_approval: OPA policy denied automated execution",
			"action_id", result.Action.ActionID, "incident_id", result.Action.IncidentID,
			"execution_mode", s.executionMode(), "approval_source", source)
	}
	switch State(result.Action.State) {
	case StatePendingApproval:
		s.logger.Info("action recorded, awaiting approval",
			"action_id", result.Action.ActionID, "incident_id", result.Action.IncidentID,
			"requires_approval", requiresApproval,
			"topic", meta.Topic, "partition", meta.Partition, "offset", meta.Offset)
	case StateExecuted:
		s.observeExecution(result.Action)
		s.logger.Info("action auto-approved and executed",
			"action_id", result.Action.ActionID, "incident_id", result.Action.IncidentID,
			"approval_source", source, "execution_mode", result.Action.ExecutionMode,
			"proposed_actions", len(result.Action.ProposedActions))
	case StateFailed:
		s.observeExecution(result.Action)
		s.logger.Error("action auto-approved but execution failed",
			"action_id", result.Action.ActionID, "incident_id", result.Action.IncidentID,
			"approval_source", source, "execution_mode", result.Action.ExecutionMode,
			"error", result.Action.FailureReason)
	}
	s.notifyLifecycle(ctx, result.Action)
	return result, nil
}

// recordDuplicate appends a duplicate_delivery audit event and returns the
// unchanged action. It never executes or approves anything.
func (s *Service) recordDuplicate(ctx context.Context, tx Tx, existing ActionRecord, meta RecordMeta) (IngestResult, error) {
	if err := tx.AppendAudit(ctx, audit.Event{
		ActionID:   existing.ActionID,
		IncidentID: existing.IncidentID,
		Event:      audit.EventDuplicateDelivery,
		Actor:      audit.ActorSystem,
		Detail: map[string]any{
			"topic":     meta.Topic,
			"partition": meta.Partition,
			"offset":    meta.Offset,
			"group":     meta.GroupID,
			"state":     existing.State,
		},
		CreatedAt: s.now().UTC(),
	}); err != nil {
		return IngestResult{}, fmt.Errorf("append duplicate audit for action %s: %w", existing.ActionID, err)
	}
	return IngestResult{Action: existing, Duplicate: true}, nil
}

// Approve records a human approval and simulates execution.
//
// State handling:
//
//	pending_approval -> approved -> executed (or failed): the normal path;
//	executed         -> 200 {outcome: already_executed, idempotent: true};
//	failed           -> 200 {outcome: already_failed, idempotent: true};
//	approved         -> completes execution at most once (recovery; normally
//	                    unreachable because approved and executed commit
//	                    atomically);
//	rejected, proposed -> ErrConflict (HTTP 409).
//
// The row is locked for the transaction and the simulated execution runs under
// that lock, so two concurrent approve calls execute the action at most once.
func (s *Service) Approve(ctx context.Context, actionID, approver, note string) (DecisionResult, error) {
	if err := ctx.Err(); err != nil {
		return DecisionResult{}, err
	}
	actionID = strings.TrimSpace(actionID)
	actor := normalizeActor(approver, audit.ActorAPI)
	note = strings.TrimSpace(note)

	var (
		result       DecisionResult
		policyDenied bool
	)
	err := s.store.WithTx(ctx, func(tx Tx) error {
		rec, err := tx.GetAction(ctx, actionID)
		if err != nil {
			return err
		}
		transitions := []StateTransition{}

		switch State(rec.State) {
		case StatePendingApproval:
			// The OPA policy is evaluated BEFORE the approval transition and
			// before any Kubernetes write. A denial leaves the row in
			// pending_approval, appends policy_denied and returns 403 to the
			// caller; the operator can still reject the action.
			pc, perr := s.checkPolicy(ctx, rec)
			if perr != nil {
				return perr
			}
			if pc.isPolicyDenied() {
				policyDenied = true
				if err := s.appendPolicyDeniedAudit(ctx, tx, rec, StatePendingApproval, StatePendingApproval, pc); err != nil {
					return err
				}
				result = DecisionResult{Action: rec, Outcome: OutcomePolicyDenied, Transitions: transitions}
				return nil
			}
			rec.DecidedBy = actor
			rec.DecisionNote = note
			rec.RejectReason = ""
			rec.ApprovalSource = ApprovalSourceAPI
			rec.AutoApproved = false
			approvedDetail := map[string]any{
				"source": ApprovalSourceAPI,
				"note":   note,
			}
			if s.executionMode() == ExecutionModeKubernetes {
				approvedDetail["execution_mode"] = ExecutionModeKubernetes
				approvedDetail["policy"] = policyAuditDetail(pc)
			}
			if err := s.transition(ctx, tx, &rec, StateApproved, actor, approvedDetail, &transitions); err != nil {
				return err
			}
			if err := s.execute(ctx, tx, &rec, &transitions, pc); err != nil {
				return err
			}
			outcome := OutcomeExecuted
			if State(rec.State) == StateFailed {
				outcome = OutcomeFailed
			}
			result = DecisionResult{Action: rec, Outcome: outcome, Transitions: transitions, ApprovalSource: ApprovalSourceAPI}
			return nil

		case StateApproved:
			// Recovery only: the approval is already recorded; finish execution
			// at most once. Re-check the policy before writing: an approval
			// recorded under different policy settings must not bypass a
			// current denial.
			pc, perr := s.checkPolicy(ctx, rec)
			if perr != nil {
				return perr
			}
			if pc.isPolicyDenied() {
				policyDenied = true
				if err := s.appendPolicyDeniedAudit(ctx, tx, rec, StateApproved, StateApproved, pc); err != nil {
					return err
				}
				result = DecisionResult{Action: rec, Outcome: OutcomePolicyDenied, Transitions: transitions}
				return nil
			}
			if err := s.execute(ctx, tx, &rec, &transitions, pc); err != nil {
				return err
			}
			outcome := OutcomeExecuted
			if State(rec.State) == StateFailed {
				outcome = OutcomeFailed
			}
			result = DecisionResult{Action: rec, Outcome: outcome, Idempotent: true, Transitions: transitions}
			return nil

		case StateExecuted:
			result = DecisionResult{Action: rec, Outcome: OutcomeAlreadyExecuted, Idempotent: true}
			return nil

		case StateFailed:
			result = DecisionResult{Action: rec, Outcome: OutcomeAlreadyFailed, Idempotent: true}
			return nil

		case StateRejected:
			return fmt.Errorf("%w: action %s was rejected and cannot be approved", ErrConflict, rec.ActionID)

		default:
			return fmt.Errorf("%w: action %s is in state %s and is not awaiting approval", ErrConflict, rec.ActionID, rec.State)
		}
	})
	if err != nil {
		return DecisionResult{}, err
	}

	s.observe(result.Transitions, result.ApprovalSource)
	if policyDenied || result.Outcome == OutcomePolicyDenied {
		s.metrics.PolicyDeniedTotal.Inc()
		denied := &PolicyDeniedError{
			ActionID: result.Action.ActionID,
			Reasons:  []string{"denied by the remediation policy; see the policy_denied audit event for details"},
			Policy:   s.policyName(),
		}
		if result.Action.State == string(StatePendingApproval) {
			denied.Reasons = s.denialReasons(result.Action.ActionID)
		}
		s.logger.Warn("approve request denied by remediation policy",
			"action_id", result.Action.ActionID, "incident_id", result.Action.IncidentID,
			"approver", actor, "state", result.Action.State, "execution_mode", s.executionMode())
		return result, denied
	}
	switch result.Outcome {
	case OutcomeExecuted:
		s.observeExecution(result.Action)
		s.logger.Info("action approved and executed",
			"action_id", result.Action.ActionID, "incident_id", result.Action.IncidentID,
			"approver", actor, "idempotent", result.Idempotent,
			"execution_mode", result.Action.ExecutionMode,
			"verified", verificationVerified(result.Action),
			"executed_at", result.Action.ExecutedAt)
	case OutcomeFailed:
		s.observeExecution(result.Action)
		s.logger.Error("action approved but execution failed",
			"action_id", result.Action.ActionID, "incident_id", result.Action.IncidentID,
			"approver", actor, "execution_mode", result.Action.ExecutionMode,
			"error", result.Action.FailureReason)
	default:
		if result.Outcome == OutcomeAlreadyExecuted || result.Outcome == OutcomeAlreadyFailed {
			s.logger.Info("approve request had no effect",
				"action_id", result.Action.ActionID, "state", result.Action.State,
				"outcome", result.Outcome, "idempotent", result.Idempotent)
		}
	}
	if result.Outcome == OutcomeExecuted || result.Outcome == OutcomeFailed {
		s.notifyLifecycle(ctx, result.Action)
	}
	return result, nil
}

// policyName returns the configured policy package name for error reporting.
func (s *Service) policyName() string {
	if s.gate != nil {
		return "edap.remediation"
	}
	return "unconfigured"
}

// denialReasons recovers the human-readable denial reasons from the
// policy_denied audit row that was just committed, so the HTTP 403 body and
// the PolicyDeniedError explain why. A failure to read them back degrades to a
// generic reason (the denial itself is already committed and enforced).
func (s *Service) denialReasons(actionID string) []string {
	events, err := s.store.ListAudit(context.Background(), audit.Filter{ActionID: actionID, Event: audit.EventPolicyDenied, Limit: 1})
	if err != nil || len(events) == 0 {
		return []string{"denied by the remediation policy; see the policy_denied audit event for details"}
	}
	raw, ok := events[0].Detail["reasons"]
	if !ok {
		return []string{"denied by the remediation policy; see the policy_denied audit event for details"}
	}
	switch v := raw.(type) {
	case []string:
		if len(v) > 0 {
			return v
		}
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if str, ok := item.(string); ok && str != "" {
				out = append(out, str)
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	return []string{"denied by the remediation policy; see the policy_denied audit event for details"}
}

// verificationVerified reports whether rec carries a verified verification
// result (for logging).
func verificationVerified(rec ActionRecord) bool {
	if rec.Verification != nil {
		return rec.Verification.Verified
	}
	return false
}

// Reject records a human rejection. Only pending_approval actions can be
// rejected; rejecting an already rejected action is an idempotent no-op, and
// rejecting any other state is ErrConflict (HTTP 409). Rejection never
// executes the action.
func (s *Service) Reject(ctx context.Context, actionID, approver, reason string) (DecisionResult, error) {
	if err := ctx.Err(); err != nil {
		return DecisionResult{}, err
	}
	actionID = strings.TrimSpace(actionID)
	actor := normalizeActor(approver, audit.ActorAPI)
	reason = strings.TrimSpace(reason)

	var result DecisionResult
	err := s.store.WithTx(ctx, func(tx Tx) error {
		rec, err := tx.GetAction(ctx, actionID)
		if err != nil {
			return err
		}
		transitions := []StateTransition{}

		switch State(rec.State) {
		case StatePendingApproval:
			rec.DecidedBy = actor
			rec.DecisionNote = reason
			rec.RejectReason = reason
			rec.ApprovalSource = ApprovalSourceAPI
			rec.AutoApproved = false
			if err := s.transition(ctx, tx, &rec, StateRejected, actor, map[string]any{
				"source": ApprovalSourceAPI,
				"reason": reason,
			}, &transitions); err != nil {
				return err
			}
			result = DecisionResult{Action: rec, Outcome: OutcomeRejected, Transitions: transitions, ApprovalSource: ApprovalSourceAPI}
			return nil

		case StateRejected:
			result = DecisionResult{Action: rec, Outcome: OutcomeAlreadyRejected, Idempotent: true}
			return nil

		default:
			return fmt.Errorf("%w: action %s is in state %s; only pending_approval actions can be rejected", ErrConflict, rec.ActionID, rec.State)
		}
	})
	if err != nil {
		return DecisionResult{}, err
	}

	s.observe(result.Transitions, result.ApprovalSource)
	if result.Outcome == OutcomeRejected {
		s.logger.Info("action rejected",
			"action_id", result.Action.ActionID, "incident_id", result.Action.IncidentID,
			"approver", actor)
	} else {
		s.logger.Info("reject request had no effect",
			"action_id", result.Action.ActionID, "state", result.Action.State,
			"outcome", result.Outcome, "idempotent", result.Idempotent)
	}
	return result, nil
}

// transition persists one state change, appends its audit event and records
// the transition for metrics. It enforces the state machine table.
func (s *Service) transition(ctx context.Context, tx Tx, rec *ActionRecord, to State, actor string, detail map[string]any, transitions *[]StateTransition) error {
	from := State(rec.State)
	if !CanTransition(from, to) {
		return fmt.Errorf("invalid state transition %q -> %q for action %s", from, to, rec.ActionID)
	}

	now := s.now().UTC()
	rec.State = string(to)
	rec.UpdatedAt = now
	switch to {
	case StateApproved:
		t := now
		rec.ApprovedAt = &t
	case StateRejected:
		t := now
		rec.RejectedAt = &t
	case StateExecuted:
		t := now
		rec.ExecutedAt = &t
	case StateFailed:
		t := now
		rec.FailedAt = &t
	}

	if err := tx.UpdateAction(ctx, *rec); err != nil {
		return fmt.Errorf("persist action %s -> %s: %w", rec.ActionID, to, err)
	}
	if err := tx.AppendAudit(ctx, audit.Event{
		ActionID:   rec.ActionID,
		IncidentID: rec.IncidentID,
		Event:      string(to),
		Actor:      actor,
		FromState:  string(from),
		ToState:    string(to),
		Detail:     detail,
		CreatedAt:  now,
	}); err != nil {
		return fmt.Errorf("append audit %s for action %s: %w", to, rec.ActionID, err)
	}
	*transitions = append(*transitions, StateTransition{From: string(from), To: string(to)})
	return nil
}

// execute runs the executor for an action that was just approved in the same
// transaction and persists executed or failed.
//
// Semantics:
//   - a cancelled context before/outside execution is returned as an error so
//     the transaction rolls back instead of recording a bogus failure;
//   - a hard executor error is persisted as `failed` (with failure_reason and
//     any partial result/verification the executor returned). The simulated
//     backend returns a zero result on error, so its historical
//     execution=null behaviour is preserved;
//   - a Kubernetes verification failure (Verification.Verified=false) is
//     persisted as `failed` with failure_reason="verification failed: ...",
//     verification.rollback_needed=true and the execution result attached. It
//     is NEVER persisted as executed;
//   - only a verified result becomes `executed`.
func (s *Service) execute(ctx context.Context, tx Tx, rec *ActionRecord, transitions *[]StateTransition, pc policyCheck) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	startedAt := s.now().UTC()
	result, err := s.exec.Execute(ctx, *rec)
	mode := s.executionMode()
	// Decide whether the executor returned a meaningful partial result BEFORE
	// filling in the default mode: a zero result (the simulated executor's
	// error path) must keep Execution=nil.
	hasData := executionResultHasData(result)
	if result.ExecutionMode == "" {
		result.ExecutionMode = mode
	}
	durationMs := int64(0)
	if !result.StartedAt.IsZero() && !result.CompletedAt.IsZero() {
		durationMs = result.CompletedAt.Sub(result.StartedAt).Milliseconds()
	} else {
		durationMs = s.now().UTC().Sub(startedAt).Milliseconds()
	}
	if durationMs < 0 {
		durationMs = 0
	}

	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		reason := err.Error()
		rec.FailureReason = reason
		if hasData {
			rec.Execution = &result
			rec.Verification = result.Verification
			rec.ExecutionMode = result.ExecutionMode
		} else {
			rec.Execution = nil
			rec.Verification = nil
			rec.ExecutionMode = mode
		}
		detail := s.executionAuditDetail(rec, pc, result, durationMs, "failed")
		detail["error"] = reason
		return s.transition(ctx, tx, rec, StateFailed, audit.ActorExecutor, detail, transitions)
	}

	rec.Execution = &result
	rec.Verification = result.Verification
	rec.ExecutionMode = result.ExecutionMode
	rec.FailureReason = ""

	if result.Verification != nil && !result.Verification.Verified {
		reason := "verification failed: " + result.Verification.Summary
		rec.FailureReason = reason
		detail := s.executionAuditDetail(rec, pc, result, durationMs, "verification_failed")
		detail["error"] = reason
		return s.transition(ctx, tx, rec, StateFailed, audit.ActorExecutor, detail, transitions)
	}
	detail := s.executionAuditDetail(rec, pc, result, durationMs, "executed")
	return s.transition(ctx, tx, rec, StateExecuted, audit.ActorExecutor, detail, transitions)
}

// observe feeds committed state transitions into Prometheus. It runs after the
// transaction commits, so a rolled-back attempt never moves a counter.
func (s *Service) observe(transitions []StateTransition, approvalSource string) {
	for _, tr := range transitions {
		if tr.To == "" {
			continue
		}
		s.metrics.ActionsTotal.WithLabelValues(tr.To).Inc()
		if tr.From != "" {
			s.metrics.ActionsCurrent.WithLabelValues(tr.From).Dec()
		}
		s.metrics.ActionsCurrent.WithLabelValues(tr.To).Inc()

		switch State(tr.To) {
		case StateApproved, StateRejected:
			source := approvalSource
			if source == "" {
				source = "unknown"
			}
			s.metrics.ApprovalsTotal.WithLabelValues(tr.To, source).Inc()
		case StateExecuted:
			s.metrics.ExecutionsTotal.WithLabelValues("executed").Inc()
		case StateFailed:
			s.metrics.ExecutionsTotal.WithLabelValues("failed").Inc()
		}
	}
}

// GetAction returns one action record.
func (s *Service) GetAction(ctx context.Context, actionID string) (ActionRecord, error) {
	return s.store.GetAction(ctx, strings.TrimSpace(actionID))
}

// ListActions returns actions newest-first. state filters by state when
// non-empty; limit 0 means the default, values above the maximum are clamped.
func (s *Service) ListActions(ctx context.Context, state string, limit int) ([]ActionRecord, error) {
	state = strings.TrimSpace(state)
	if state != "" && !State(state).Valid() {
		return nil, fmt.Errorf("%w: unknown state %q (want one of %s)", ErrInvalidArgument, state, stateNames())
	}
	return s.store.ListActions(ctx, ListFilter{
		State: state,
		Limit: clampLimit(limit, DefaultActionsLimit, MaxActionsLimit),
	})
}

// ListAudit returns audit events newest-first. event filters by event name
// when non-empty; limit 0 means the default, values above the maximum are
// clamped.
func (s *Service) ListAudit(ctx context.Context, filter audit.Filter) ([]audit.Event, error) {
	filter.ActionID = strings.TrimSpace(filter.ActionID)
	filter.Event = strings.TrimSpace(filter.Event)
	if filter.Event != "" && !audit.IsKnownEvent(filter.Event) {
		return nil, fmt.Errorf("%w: unknown audit event %q (want one of %s)", ErrInvalidArgument, filter.Event, strings.Join(audit.Events, ", "))
	}
	filter.Limit = clampLimit(filter.Limit, DefaultAuditLimit, MaxAuditLimit)
	return s.store.ListAudit(ctx, filter)
}

// Health checks the store (used by GET /healthz).
func (s *Service) Health(ctx context.Context) error {
	return s.store.Ping(ctx)
}

// RefreshGauges reloads edap_executor_actions_current from persisted state.
// It is called once at startup so a restarted executor reports existing rows.
func (s *Service) RefreshGauges(ctx context.Context) error {
	counts, err := s.store.CountByState(ctx)
	if err != nil {
		return err
	}
	for _, st := range States {
		s.metrics.ActionsCurrent.WithLabelValues(string(st)).Set(float64(counts[st]))
	}
	return nil
}

// normalizeActor trims a caller-supplied approver name and falls back to
// fallback when empty. It is bounded to keep audit rows and labels sane.
func normalizeActor(raw, fallback string) string {
	actor := strings.TrimSpace(raw)
	if actor == "" {
		return fallback
	}
	if runes := []rune(actor); len(runes) > 120 {
		actor = string(runes[:120])
	}
	return actor
}

func clampLimit(limit, def, max int) int {
	if limit <= 0 {
		return def
	}
	if limit > max {
		return max
	}
	return limit
}

func stateNames() string {
	names := make([]string, len(States))
	for i, st := range States {
		names[i] = string(st)
	}
	return strings.Join(names, ", ")
}
