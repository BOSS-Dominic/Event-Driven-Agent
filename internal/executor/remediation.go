package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/audit"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/policy"
)

// ErrPolicyDenied is the sentinel wrapped by PolicyDeniedError; HTTP maps it to
// 403 and tests can match it with errors.Is.
var ErrPolicyDenied = errors.New("remediation policy denied")

// PolicyDeniedError is returned by Service.Approve when the OPA policy refuses
// to authorize the action's operations. The decision and the policy_denied
// audit row are already committed, the action state is unchanged
// (pending_approval), and no Kubernetes write was attempted.
type PolicyDeniedError struct {
	ActionID   string
	Reasons    []string
	Operations []string
	Policy     string
}

func (e *PolicyDeniedError) Error() string {
	reasons := strings.Join(e.Reasons, "; ")
	if reasons == "" {
		reasons = "denied by policy"
	}
	return fmt.Sprintf("policy denied action %s: %s", e.ActionID, reasons)
}

// Unwrap lets errors.Is(err, ErrPolicyDenied) match.
func (e *PolicyDeniedError) Unwrap() error { return ErrPolicyDenied }

// PolicyDenied reports whether err is an OPA policy denial.
func PolicyDenied(err error) (*PolicyDeniedError, bool) {
	var denied *PolicyDeniedError
	if errors.As(err, &denied) {
		return denied, true
	}
	return nil, false
}

// policyCheck is the aggregate result of gating every structured operation of
// one action through OPA.
type policyCheck struct {
	Allow     bool
	Reasons   []string
	Evaluated []policy.Decision
	Policy    string
	// Operations are the operation labels used for metrics/audit ("text" when
	// the action carries no structured operation).
	Operations []string
}

// isPolicyDenied reports whether this check blocks execution.
func (pc policyCheck) isPolicyDenied() bool { return !pc.Allow }

// checkPolicy gates one action through the OPA policy. It is only active for
// the Kubernetes backend: the simulated backend never writes to the cluster, so
// keep its existing behaviour (and tests) unchanged.
//
// It fails closed: a missing evaluator for the Kubernetes backend, an OPA
// evaluation error, or a malformed/empty decision all prevent execution.
func (s *Service) checkPolicy(ctx context.Context, rec ActionRecord) (policyCheck, error) {
	pc := policyCheck{Allow: true, Policy: policy.PolicyName, Operations: structuredOperationLabels(rec.ProposedActions)}
	if s.executionMode() != ExecutionModeKubernetes {
		pc.Policy = "not-required (simulated backend)"
		return pc, nil
	}
	if s.gate == nil {
		pc.Allow = false
		pc.Policy = "unconfigured"
		pc.Reasons = []string{"no remediation policy evaluator is configured for the kubernetes backend; refusing all writes"}
		return pc, nil
	}

	requests := make([]policy.Request, 0, len(rec.ProposedActions))
	for _, p := range rec.ProposedActions {
		if !p.Structured() {
			continue
		}
		requests = append(requests, policy.Request{
			ActionID:   rec.ActionID,
			IncidentID: rec.IncidentID,
			Operation:  p.Operation,
			Namespace:  p.Namespace,
			Deployment: p.Deployment,
			Params:     p.ParamsMap(),
		})
	}
	if len(requests) == 0 {
		// Text-only suggestions have no executable operation for the real
		// backend. Ask OPA with an empty operation so the refusal is a real
		// policy decision (operation "" is not in allowed_operations) and gets
		// a policy_denied audit row + metric.
		requests = append(requests, policy.Request{ActionID: rec.ActionID, IncidentID: rec.IncidentID})
	}

	pc.Allow = true
	seen := make(map[string]struct{})
	for _, req := range requests {
		dec, err := s.gate.Evaluate(ctx, req)
		if err != nil {
			return policyCheck{}, fmt.Errorf("policy evaluation failed: %w", err)
		}
		pc.Evaluated = append(pc.Evaluated, dec)
		if dec.Allow {
			continue
		}
		pc.Allow = false
		for _, reason := range dec.Reasons {
			r := reason
			if len(requests) > 1 {
				r = fmt.Sprintf("%s %s/%s: %s", req.Operation, req.Namespace, req.Deployment, reason)
			}
			if _, dup := seen[r]; dup {
				continue
			}
			seen[r] = struct{}{}
			pc.Reasons = append(pc.Reasons, r)
		}
	}
	if !pc.Allow && len(pc.Reasons) == 0 {
		pc.Reasons = []string{"denied by policy with no reason (failing closed)"}
	}
	return pc, nil
}

// policyAuditDetail renders the policy decision for audit details. It includes
// the policy package, overall allow flag, per-operation decisions and the
// denial reasons (when denied).
func policyAuditDetail(pc policyCheck) map[string]any {
	decisions := make([]map[string]any, 0, len(pc.Evaluated))
	for _, d := range pc.Evaluated {
		decisions = append(decisions, map[string]any{
			"operation":  d.Operation,
			"namespace":  d.Namespace,
			"deployment": d.Deployment,
			"allow":      d.Allow,
			"reasons":    d.Reasons,
		})
	}
	detail := map[string]any{
		"policy":    pc.Policy,
		"allow":     pc.Allow,
		"evaluated": len(pc.Evaluated),
		"decisions": decisions,
	}
	if len(pc.Reasons) > 0 {
		detail["reasons"] = pc.Reasons
	}
	return detail
}

// policyDeniedAuditDetail is the detail of a policy_denied audit event. It
// records the evaluated targets and reasons and is self-contained enough to
// explain the denial without re-reading the action message.
func policyDeniedAuditDetail(rec ActionRecord, pc policyCheck) map[string]any {
	detail := policyAuditDetail(pc)
	detail["execution_mode"] = ExecutionModeKubernetes
	detail["operation"] = strings.Join(pc.Operations, ",")
	targets := make([]map[string]any, 0, len(rec.ProposedActions))
	for _, p := range rec.ProposedActions {
		if !p.Structured() {
			continue
		}
		targets = append(targets, map[string]any{
			"operation":  p.Operation,
			"namespace":  p.Namespace,
			"deployment": p.Deployment,
			"params":     p.ParamsMap(),
		})
	}
	// Always present: an empty list makes it explicit that a text-only action
	// carried no executable target.
	detail["targets"] = targets
	return detail
}

// appendPolicyDeniedAudit appends the policy_denied trail entry without
// changing the action state. from/to describe the state in which the denial
// happened (equal when the state is unchanged).
func (s *Service) appendPolicyDeniedAudit(ctx context.Context, tx Tx, rec ActionRecord, from, to State, pc policyCheck) error {
	if err := tx.AppendAudit(ctx, audit.Event{
		ActionID:   rec.ActionID,
		IncidentID: rec.IncidentID,
		Event:      audit.EventPolicyDenied,
		Actor:      audit.ActorPolicy,
		FromState:  string(from),
		ToState:    string(to),
		Detail:     policyDeniedAuditDetail(rec, pc),
		CreatedAt:  s.now().UTC(),
	}); err != nil {
		return fmt.Errorf("append policy_denied audit for action %s: %w", rec.ActionID, err)
	}
	return nil
}

// structuredOperationLabels returns one label per structured proposed
// operation, or ["text"] when the action has none. Used for operations_total
// labels and audit `operation`.
func structuredOperationLabels(actions []ProposedAction) []string {
	out := make([]string, 0, len(actions))
	for _, a := range actions {
		if a.Structured() {
			out = append(out, a.Operation)
		}
	}
	if len(out) == 0 {
		return []string{OperationText}
	}
	return out
}

// operationLabels returns one label per proposed action (structured operation
// or "text"). Used for the simulated backend's operations_total labels.
func operationLabels(actions []ProposedAction) []string {
	out := make([]string, 0, len(actions))
	for _, a := range actions {
		if a.Structured() {
			out = append(out, a.Operation)
		} else {
			out = append(out, OperationText)
		}
	}
	if len(out) == 0 {
		return []string{OperationText}
	}
	return out
}

// actionCreatedAt is the proxy MTTR start: the action message's created_at
// (when the agent proposed it) when available, else the executor's ingest time.
func actionCreatedAt(action ActionRecord) time.Time {
	if len(action.Message) > 0 {
		var msg ActionMessage
		if err := json.Unmarshal(action.Message, &msg); err == nil && !msg.CreatedAt.IsZero() {
			return msg.CreatedAt
		}
	}
	return action.CreatedAt
}

// verificationAuditDetail renders a VerificationResult for audit detail.
func verificationAuditDetail(v *VerificationResult) map[string]any {
	if v == nil {
		return nil
	}
	checks := make([]map[string]any, 0, len(v.Checks))
	for _, c := range v.Checks {
		checks = append(checks, map[string]any{
			"name":   c.Name,
			"passed": c.Passed,
			"detail": c.Detail,
		})
	}
	detail := map[string]any{
		"verified":        v.Verified,
		"rollback_needed": v.RollbackNeeded,
		"summary":         v.Summary,
		"duration_ms":     v.DurationMs,
		"checks":          checks,
	}
	if v.VerifiedAt != nil {
		detail["verified_at"] = v.VerifiedAt.UTC().Format(time.RFC3339Nano)
	}
	return detail
}

// executionAuditDetail builds the detail map of executed/failed audit events.
// Existing keys for the simulated backend (simulated, summary, action_count,
// error) are preserved; the Kubernetes backend adds policy, execution_mode,
// verification, duration and (on verified execution) MTTR proxy fields.
func (s *Service) executionAuditDetail(rec *ActionRecord, pc policyCheck, result ExecutionResult, durationMs int64, outcome string) map[string]any {
	mode := result.ExecutionMode
	if mode == "" {
		mode = s.executionMode()
	}
	detail := map[string]any{
		"execution_mode": mode,
		"duration_ms":    durationMs,
	}
	if result.Simulated {
		detail["simulated"] = true
	}
	if mode == ExecutionModeKubernetes {
		detail["result"] = outcome
		detail["summary"] = result.Summary
		detail["action_count"] = len(result.Actions)
		detail["operations"] = structuredOperationLabels(rec.ProposedActions)
		detail["policy"] = policyAuditDetail(pc)
		if result.Verification != nil {
			detail["verification"] = verificationAuditDetail(result.Verification)
			detail["verification_duration_ms"] = result.Verification.DurationMs
			detail["rollback_needed"] = result.Verification.RollbackNeeded
			if result.Verification.Verified {
				detail["verification_verified"] = true
			}
		}
		for _, step := range result.Actions {
			if step.Operation == OperationRollback {
				detail["rollback"] = true
				break
			}
		}
		if outcome == "executed" && result.Verification != nil && result.Verification.Verified {
			createdAt := actionCreatedAt(*rec)
			executedAt := s.now().UTC()
			if rec.ExecutedAt != nil {
				executedAt = *rec.ExecutedAt
			}
			mttr := executedAt.Sub(createdAt)
			if mttr < 0 {
				mttr = 0
			}
			detail["mttr_seconds"] = mttr.Seconds()
			detail["action_created_at"] = createdAt.UTC().Format(time.RFC3339Nano)
		}
		return detail
	}

	// Simulated backend: keep the historical detail shape and add the mode and
	// execution duration; no policy/verification fields are produced because no
	// cluster write or verification happens.
	detail["summary"] = result.Summary
	detail["action_count"] = len(result.Actions)
	return detail
}

// observeExecution feeds the execution-level Prometheus metrics after the
// transaction committed: operations_total, verification_seconds/failures,
// MTTR proxy and rollback counters/rate.
func (s *Service) observeExecution(rec ActionRecord) {
	mode := rec.ExecutionMode
	if mode == "" {
		mode = s.executionMode()
	}
	real := mode == ExecutionModeKubernetes

	var ops []string
	if real {
		ops = structuredOperationLabels(rec.ProposedActions)
	} else {
		ops = operationLabels(rec.ProposedActions)
	}

	resultLabel := OperationResultFailed
	switch State(rec.State) {
	case StateExecuted:
		if real {
			resultLabel = OperationResultVerified
		} else {
			resultLabel = OperationResultSimulated
		}
	case StateFailed:
		if strings.HasPrefix(rec.FailureReason, "verification failed:") {
			resultLabel = OperationResultVerificationFailed
		} else {
			resultLabel = OperationResultFailed
		}
	}
	s.metrics.ObserveOperations(ops, resultLabel, real)

	exec := rec.Execution
	if exec == nil || exec.Verification == nil {
		return
	}
	verificationRan := rec.State == string(StateExecuted) || strings.HasPrefix(rec.FailureReason, "verification failed:")
	if !verificationRan {
		return
	}
	s.metrics.ObserveVerification(time.Duration(exec.Verification.DurationMs)*time.Millisecond, exec.Verification.Verified)
	if real && exec.Verification.Verified {
		executedAt := rec.UpdatedAt
		if rec.ExecutedAt != nil {
			executedAt = *rec.ExecutedAt
		}
		s.metrics.ObserveMTTR(executedAt.Sub(actionCreatedAt(rec)))
	}
}

// executionResultHasData reports whether an executor returned a meaningful
// partial result alongside an error. The default simulated failure path returns
// a zero result and keeps Execution=nil (existing contract).
func executionResultHasData(result ExecutionResult) bool {
	return result.ExecutionMode != "" || result.Simulated || result.Summary != "" ||
		len(result.Actions) > 0 || result.Verification != nil ||
		!result.StartedAt.IsZero() || !result.CompletedAt.IsZero()
}
