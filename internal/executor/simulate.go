package executor

import (
	"context"
	"fmt"
	"time"
)

// Executor performs a proposed action. SimulatedExecutor is the default and
// never mutates Kubernetes or any other external system. KubernetesExecutor is
// the opt-in real backend (EXECUTOR_BACKEND=kubernetes); it is gated by the
// OPA policy and human approval. The interface also lets tests inject a
// failing/fake executor.
type Executor interface {
	Execute(ctx context.Context, action ActionRecord) (ExecutionResult, error)
}

// ExecutionModeReporter is implemented by executors that can name their
// backend mode ("simulated" or "kubernetes"). Service uses it for
// health/audit/metrics.
type ExecutionModeReporter interface {
	ExecutionMode() string
}

// HealthChecker is implemented by executors that have an external dependency
// worth reporting from GET /healthz (the Kubernetes backend checks API
// reachability).
type HealthChecker interface {
	Health(ctx context.Context) error
}

// SimulatedExecutor records what the executor would have done for each
// proposed action, without touching any cluster. It performs no I/O, so it is
// safe to run inside the approval transaction: the simulated execution happens
// exactly once, together with the persisted state change.
type SimulatedExecutor struct {
	now func() time.Time
}

// NewSimulatedExecutor returns the default simulated executor.
func NewSimulatedExecutor() *SimulatedExecutor {
	return &SimulatedExecutor{now: time.Now}
}

// ExecutionMode implements ExecutionModeReporter.
func (s *SimulatedExecutor) ExecutionMode() string { return ExecutionModeSimulated }

// Execute builds the simulated result for action. The only error it can return
// is a cancelled context, which the service treats as "roll back, do not mark
// the action failed".
func (s *SimulatedExecutor) Execute(ctx context.Context, action ActionRecord) (ExecutionResult, error) {
	if err := ctx.Err(); err != nil {
		return ExecutionResult{}, err
	}

	started := s.now().UTC()
	steps := make([]SimulatedStep, 0, len(action.ProposedActions))
	for i, proposed := range action.ProposedActions {
		steps = append(steps, SimulatedStep{
			Index:      i,
			Action:     proposed.Action,
			Target:     proposed.Target,
			Reason:     proposed.Reason,
			Result:     simulatedStepResult(proposed),
			Operation:  proposed.Operation,
			Namespace:  proposed.Namespace,
			Deployment: proposed.Deployment,
		})
	}
	completed := s.now().UTC()

	return ExecutionResult{
		Simulated:     true,
		ExecutionMode: ExecutionModeSimulated,
		Summary: fmt.Sprintf(
			"simulated %d proposed action(s) for incident %s; no Kubernetes or external change was made",
			len(steps), action.IncidentID,
		),
		Actions:     steps,
		StartedAt:   started,
		CompletedAt: completed,
	}, nil
}

func simulatedStepResult(a ProposedAction) string {
	target := a.Target
	if target == "" {
		target = "(unspecified target)"
	}
	return fmt.Sprintf("simulated: would apply %q to %s; no change was made", a.Action, target)
}
