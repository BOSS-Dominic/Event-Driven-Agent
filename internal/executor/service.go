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
)

// ServiceConfig controls the approval policy and clock.
type ServiceConfig struct {
	// AutoApprove is the automated-evaluation mode (EXECUTOR_AUTO_APPROVE=true):
	// every ingested action is approved and simulated immediately, including
	// actions with requires_approval=true. Default false keeps human approval
	// for requires_approval=true actions.
	AutoApprove bool
	// Now overrides the clock in tests; nil means time.Now.
	Now func() time.Time
}

// Service is the executor's domain layer. It owns the approval state machine,
// the (simulated) execution, and the atomic write of state + audit through a
// Store. The same Service is used by the Kafka processor (ingest) and the HTTP
// API (approve/reject/read), so both paths apply identical rules.
type Service struct {
	store   Store
	exec    Executor
	metrics *Metrics
	logger  *slog.Logger
	policy  ServiceConfig
	now     func() time.Time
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
	return &Service{store: store, exec: exec, metrics: m, logger: logger, policy: cfg, now: now}
}

// AutoApprove reports whether automated-evaluation mode is enabled.
func (s *Service) AutoApprove() bool { return s.policy.AutoApprove }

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

	var result IngestResult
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
			decider, note := audit.ActorAutoApprove, "EXECUTOR_AUTO_APPROVE=true"
			if source == ApprovalSourcePolicy {
				decider, note = audit.ActorPolicy, "effective requires_approval=false"
			}
			rec.AutoApproved = true
			rec.ApprovalSource = source
			rec.DecidedBy = decider
			rec.DecisionNote = note
			if err := s.transition(ctx, tx, &rec, StateApproved, decider, map[string]any{
				"source": source,
				"note":   note,
			}, &transitions); err != nil {
				return err
			}
			// A cancelled context aborts and rolls back; an execution error is
			// persisted as the failed state.
			if err := s.execute(ctx, tx, &rec, &transitions); err != nil {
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
	switch State(result.Action.State) {
	case StatePendingApproval:
		s.logger.Info("action recorded, awaiting approval",
			"action_id", result.Action.ActionID, "incident_id", result.Action.IncidentID,
			"requires_approval", requiresApproval,
			"topic", meta.Topic, "partition", meta.Partition, "offset", meta.Offset)
	case StateExecuted:
		s.logger.Info("action auto-approved and simulated",
			"action_id", result.Action.ActionID, "incident_id", result.Action.IncidentID,
			"approval_source", source, "proposed_actions", len(result.Action.ProposedActions))
	case StateFailed:
		s.logger.Error("action auto-approved but simulated execution failed",
			"action_id", result.Action.ActionID, "incident_id", result.Action.IncidentID,
			"approval_source", source, "error", result.Action.FailureReason)
	}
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
			rec.DecisionNote = note
			rec.RejectReason = ""
			rec.ApprovalSource = ApprovalSourceAPI
			rec.AutoApproved = false
			if err := s.transition(ctx, tx, &rec, StateApproved, actor, map[string]any{
				"source": ApprovalSourceAPI,
				"note":   note,
			}, &transitions); err != nil {
				return err
			}
			if err := s.execute(ctx, tx, &rec, &transitions); err != nil {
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
			// at most once.
			if err := s.execute(ctx, tx, &rec, &transitions); err != nil {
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
	switch result.Outcome {
	case OutcomeExecuted:
		s.logger.Info("action approved and simulated",
			"action_id", result.Action.ActionID, "incident_id", result.Action.IncidentID,
			"approver", actor, "idempotent", result.Idempotent,
			"executed_at", result.Action.ExecutedAt)
	case OutcomeFailed:
		s.logger.Error("action approved but simulated execution failed",
			"action_id", result.Action.ActionID, "incident_id", result.Action.IncidentID,
			"approver", actor, "error", result.Action.FailureReason)
	default:
		s.logger.Info("approve request had no effect",
			"action_id", result.Action.ActionID, "state", result.Action.State,
			"outcome", result.Outcome, "idempotent", result.Idempotent)
	}
	return result, nil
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

// execute runs the (simulated) executor for an action that was just approved
// in the same transaction and persists executed or failed.
//
// A cancelled context is returned as an error so the transaction rolls back
// instead of recording a bogus failure. Any other executor error is persisted
// as the failed state (with the error as failure_reason).
func (s *Service) execute(ctx context.Context, tx Tx, rec *ActionRecord, transitions *[]StateTransition) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	result, err := s.exec.Execute(ctx, *rec)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		reason := err.Error()
		rec.FailureReason = reason
		rec.Execution = nil
		return s.transition(ctx, tx, rec, StateFailed, audit.ActorExecutor, map[string]any{"error": reason}, transitions)
	}

	rec.Execution = &result
	rec.FailureReason = ""
	return s.transition(ctx, tx, rec, StateExecuted, audit.ActorExecutor, map[string]any{
		"simulated":    result.Simulated,
		"summary":      result.Summary,
		"action_count": len(result.Actions),
	}, transitions)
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
