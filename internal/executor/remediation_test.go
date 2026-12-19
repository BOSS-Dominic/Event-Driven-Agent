package executor

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/audit"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/policy"
)

// --- helpers -----------------------------------------------------------------

func intPtr(i int) *int           { return &i }
func floatPtr(f float64) *float64 { return &f }

// remediationPolicyPath points at the real Rego policy evaluated by OPA.
func remediationPolicyPath(t *testing.T) string {
	t.Helper()
	p := filepath.Join("..", "..", "deploy", "policies", "remediation.rego")
	if _, err := os.Stat(p); err != nil {
		t.Fatalf("policy file not found at %s: %v", p, err)
	}
	return p
}

// newTestPolicy loads the real Rego policy file (deploy/policies/remediation.rego)
// through the same OPA evaluator the executor uses.
func newTestPolicy(t *testing.T, namespaces ...string) *policy.Evaluator {
	t.Helper()
	if len(namespaces) == 0 {
		namespaces = []string{"faults"}
	}
	ev, err := policy.NewEvaluator(remediationPolicyPath(t), namespaces, nil)
	if err != nil {
		t.Fatalf("policy.NewEvaluator: %v", err)
	}
	return ev
}

// structuredMessage builds a contract-valid action message carrying the given
// proposed actions (structured or text-only).
func structuredMessage(t *testing.T, actionID string, actions ...ProposedAction) (ActionMessage, []byte) {
	t.Helper()
	msg := ActionMessage{
		SchemaVersion:    ActionSchemaVersion,
		ActionID:         actionID,
		IncidentID:       "incident-" + actionID,
		IncidentType:     "pod_pending",
		Fingerprint:      "fp-" + actionID,
		Status:           ActionStatusProposed,
		RequiresApproval: boolPtr(true),
		Diagnosis: &Diagnosis{
			Status:           "diagnosed",
			RootCause:        "root cause for " + actionID,
			Confidence:       floatPtr(0.92),
			Evidence:         []Evidence{{Source: "kubectl", Detail: "evidence for " + actionID}},
			Actions:          actions,
			RequiresApproval: boolPtr(true),
			Summary:          "script-produced test action",
		},
		Agent: &AgentMeta{
			Model:         strPtr("test-model"),
			PromptVersion: strPtr("test-prompt-v1"),
			Steps:         intPtr(0),
			ToolCalls:     intPtr(0),
			Tools:         []string{},
		},
		// Two minutes before the fake clock's first tick (15:00:01), so the MTTR
		// proxy is positive and deterministic.
		CreatedAt: time.Date(2026, 12, 18, 14, 58, 0, 0, time.UTC),
	}
	if err := msg.Validate(); err != nil {
		t.Fatalf("test action message invalid: %v", err)
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		t.Fatalf("marshal test action: %v", err)
	}
	return msg, raw
}

// kubeServiceEnv wires a Service over MemoryStore with the real OPA policy and
// the Kubernetes backend on top of the in-memory fakeKube.
type kubeServiceEnv struct {
	t       *testing.T
	store   *MemoryStore
	fake    *fakeKube
	exec    *KubernetesExecutor
	metrics *Metrics
	svc     *Service
	clock   *fakeClock
}

func newKubeServiceEnv(t *testing.T, autoApprove bool, verifyTimeout time.Duration, notifier Notifier) *kubeServiceEnv {
	t.Helper()
	store := NewMemoryStore()
	fake := newFakeKube()
	if verifyTimeout <= 0 {
		verifyTimeout = 300 * time.Millisecond
	}
	exec := NewKubernetesExecutor(fake, KubernetesConfig{VerifyTimeout: verifyTimeout, PollInterval: 10 * time.Millisecond}, discardLogger())
	m := NewMetrics()
	clock := newFakeClock()
	svc := NewService(store, exec, m, ServiceConfig{
		AutoApprove: autoApprove,
		Policy:      newTestPolicy(t),
		Notifier:    notifier,
		Now:         clock.Now,
	}, discardLogger())
	return &kubeServiceEnv{t: t, store: store, fake: fake, exec: exec, metrics: m, svc: svc, clock: clock}
}

func (e *kubeServiceEnv) ingest(actionID string, actions ...ProposedAction) IngestResult {
	e.t.Helper()
	msg, raw := structuredMessage(e.t, actionID, actions...)
	res, err := e.svc.Ingest(context.Background(), msg, raw, testMeta(0, 0))
	if err != nil {
		e.t.Fatalf("Ingest(%s): %v", actionID, err)
	}
	return res
}

func (e *kubeServiceEnv) auditEvents(actionID string) []audit.Event {
	e.t.Helper()
	return auditForAction(e.t, e.store, actionID)
}

func seedPendingCPU(f *fakeKube) {
	f.addDeployment(seedDeployment("faults", "pending-cpu", "nginx:1.27-alpine", 1, resourcesOf("100", "100", "32Mi", "32Mi")))
}

func patchPendingCPU() ProposedAction {
	return ProposedAction{
		Action: "Patch CPU request/limit of pending-cpu to 2 cores", Target: "deployment/faults/pending-cpu",
		Reason: "100-core request is unschedulable", Operation: OperationPatch,
		Namespace: "faults", Deployment: "pending-cpu",
		Params: &ActionParams{Container: "app", CPURequest: "2", CPULimit: "2"},
	}
}

func scaleAction(name string, replicas int) ProposedAction {
	return ProposedAction{
		Action: "Scale " + name, Target: "deployment/faults/" + name, Reason: "load",
		Operation: OperationScale, Namespace: "faults", Deployment: name,
		Params: &ActionParams{Replicas: intPtr(replicas)},
	}
}

func rollbackAction(name string, toRevision *int) ProposedAction {
	return ProposedAction{
		Action: "Roll back " + name, Target: "deployment/faults/" + name, Reason: "bad rollout",
		Operation: OperationRollback, Namespace: "faults", Deployment: name,
		Params: &ActionParams{ToRevision: toRevision},
	}
}

func checkPassed(t *testing.T, v *VerificationResult, name string) *VerificationCheck {
	t.Helper()
	if v == nil {
		t.Fatalf("verification is nil, want check %q", name)
	}
	c := checkByName(v.Checks, name)
	if c == nil {
		t.Fatalf("verification has no check %q (have %+v)", name, v.Checks)
	}
	return c
}

// --- policy gate: deny -------------------------------------------------------

func TestPolicyDeniedApproveStaysPendingAndAudits(t *testing.T) {
	cases := []struct {
		name       string
		actions    []ProposedAction
		wantReason string
	}{
		{
			name:       "replicas above cap",
			actions:    []ProposedAction{scaleAction("pending-cpu", 5)},
			wantReason: "params.replicas 5 exceeds the maximum of 3",
		},
		{
			name: "namespace kube-system",
			actions: []ProposedAction{{
				Action: "scale coredns", Operation: OperationScale, Namespace: "kube-system", Deployment: "coredns",
				Params: &ActionParams{Replicas: intPtr(1)},
			}},
			wantReason: `namespace "kube-system" is not allowed`,
		},
		{
			name: "namespace monitoring",
			actions: []ProposedAction{{
				Action: "patch prometheus", Operation: OperationPatch, Namespace: "monitoring", Deployment: "prometheus",
				Params: &ActionParams{CPURequest: "1"},
			}},
			wantReason: `namespace "monitoring" is not allowed`,
		},
		{
			name: "cpu above cap",
			actions: []ProposedAction{{
				Action: "patch cpu 50", Operation: OperationPatch, Namespace: "faults", Deployment: "pending-cpu",
				Params: &ActionParams{Container: "app", CPURequest: "50"},
			}},
			wantReason: `params.cpu_request "50" exceeds the maximum of 8 CPU`,
		},
		{
			name: "memory above cap",
			actions: []ProposedAction{{
				Action: "patch memory 9Gi", Operation: OperationPatch, Namespace: "faults", Deployment: "pending-cpu",
				Params: &ActionParams{MemoryRequest: "9Gi"},
			}},
			wantReason: `params.memory_request "9Gi" exceeds`,
		},
		{
			name:       "missing replicas",
			actions:    []ProposedAction{scaleAction("pending-cpu", 0)},
			wantReason: "params.replicas 0", // replaced below with a params-less action
		},
		{
			name:       "missing deployment",
			actions:    []ProposedAction{scaleAction("", 1)},
			wantReason: "deployment is required",
		},
		{
			name: "unknown operation",
			actions: []ProposedAction{{
				Action: "delete deployment", Operation: "delete_deployment", Namespace: "faults", Deployment: "pending-cpu",
			}},
			wantReason: `operation "delete_deployment" is not allowed`,
		},
		{
			name: "text-only suggestion",
			actions: []ProposedAction{{
				Action: "Check the PVC storage class", Target: "pvc/faults/data-pvc", Reason: "advisory",
			}},
			wantReason: `operation "" is not allowed`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// The "missing replicas" row uses a params-less scale action instead
			// of replicas=0 (which is allowed); build it here for clarity.
			if tc.name == "missing replicas" {
				tc.actions = []ProposedAction{{
					Action: "scale without replicas", Operation: OperationScale, Namespace: "faults", Deployment: "pending-cpu",
					Params: &ActionParams{},
				}}
				tc.wantReason = "scale_deployment requires params.replicas"
			}
			env := newKubeServiceEnv(t, false, 0, nil)
			seedPendingCPU(env.fake)
			env.ingest("deny-"+strings.ReplaceAll(tc.name, " ", "-"), tc.actions...)
			actionID := "deny-" + strings.ReplaceAll(tc.name, " ", "-")

			res, err := env.svc.Approve(context.Background(), actionID, "alice", "try it")
			if err == nil {
				t.Fatalf("Approve returned nil error; want policy denial (result=%+v)", res)
			}
			if !errors.Is(err, ErrPolicyDenied) {
				t.Fatalf("error = %v, want ErrPolicyDenied", err)
			}
			denied, ok := PolicyDenied(err)
			if !ok {
				t.Fatalf("PolicyDenied(err) = false for %v", err)
			}
			if !strings.Contains(strings.Join(denied.Reasons, " | "), tc.wantReason) {
				t.Errorf("denial reasons %q do not contain %q", denied.Reasons, tc.wantReason)
			}
			if denied.Policy != "edap.remediation" {
				t.Errorf("denied.Policy = %q", denied.Policy)
			}
			if res.Outcome != OutcomePolicyDenied {
				t.Errorf("outcome = %q, want %q", res.Outcome, OutcomePolicyDenied)
			}
			if res.Action.State != string(StatePendingApproval) {
				t.Errorf("state = %q, want pending_approval (state must not change on denial)", res.Action.State)
			}
			if res.Action.DecidedBy != "" || res.Action.ApprovedAt != nil || res.Action.ExecutedAt != nil || res.Action.FailedAt != nil {
				t.Errorf("decision/execution fields changed on denial: %+v", res.Action)
			}
			if env.fake.patchCalls != 0 {
				t.Errorf("patchCalls = %d, want 0 (no Kubernetes write on policy denial)", env.fake.patchCalls)
			}

			events := env.auditEvents(actionID)
			if got, want := auditNames(events), []string{audit.EventProposed, audit.EventPendingApproval, audit.EventPolicyDenied}; !equalStrings(got, want) {
				t.Fatalf("audit events = %v, want %v", got, want)
			}
			deniedEv := events[2]
			if deniedEv.Actor != audit.ActorPolicy || deniedEv.FromState != string(StatePendingApproval) || deniedEv.ToState != string(StatePendingApproval) {
				t.Errorf("policy_denied audit = %+v", deniedEv)
			}
			if deniedEv.Detail["execution_mode"] != ExecutionModeKubernetes {
				t.Errorf("policy_denied detail execution_mode = %v", deniedEv.Detail["execution_mode"])
			}
			if deniedEv.Detail["allow"] != false {
				t.Errorf("policy_denied detail allow = %v, want false", deniedEv.Detail["allow"])
			}
			if _, ok := deniedEv.Detail["reasons"]; !ok {
				t.Errorf("policy_denied detail has no reasons: %+v", deniedEv.Detail)
			}
			if _, ok := deniedEv.Detail["targets"]; !ok {
				t.Errorf("policy_denied detail has no targets: %+v", deniedEv.Detail)
			}

			wantMetric(t, "policy_denied_total", testutil.ToFloat64(env.metrics.PolicyDeniedTotal), 1)
			wantMetric(t, "actions_total{pending_approval}", testutil.ToFloat64(env.metrics.ActionsTotal.WithLabelValues("pending_approval")), 1)
			wantMetric(t, "actions_total{approved}", testutil.ToFloat64(env.metrics.ActionsTotal.WithLabelValues("approved")), 0)
			wantMetric(t, "executions_total{executed}", testutil.ToFloat64(env.metrics.ExecutionsTotal.WithLabelValues("executed")), 0)

			// Repeating the approve attempt is denied again and audited again;
			// it still performs no write.
			res2, err2 := env.svc.Approve(context.Background(), actionID, "alice", "try again")
			if !errors.Is(err2, ErrPolicyDenied) || res2.Action.State != string(StatePendingApproval) {
				t.Fatalf("second approve = %+v, %v; want denied and pending", res2, err2)
			}
			if env.fake.patchCalls != 0 {
				t.Errorf("patchCalls after second denial = %d, want 0", env.fake.patchCalls)
			}
			if got := len(env.auditEvents(actionID)); got != 4 {
				t.Errorf("audit rows after second denial = %d, want 4", got)
			}
			wantMetric(t, "policy_denied_total after second attempt", testutil.ToFloat64(env.metrics.PolicyDeniedTotal), 2)

			// The operator can still reject a policy-denied action.
			rej, err := env.svc.Reject(context.Background(), actionID, "bob", "policy said no")
			if err != nil || rej.Outcome != OutcomeRejected || rej.Action.State != string(StateRejected) {
				t.Fatalf("Reject after denial = %+v, %v; want rejected", rej, err)
			}
			events = env.auditEvents(actionID)
			if got, want := auditNames(events), []string{audit.EventProposed, audit.EventPendingApproval, audit.EventPolicyDenied, audit.EventPolicyDenied, audit.EventRejected}; !equalStrings(got, want) {
				t.Errorf("audit events after reject = %v, want %v", got, want)
			}
		})
	}
}

func TestPolicyDeniedMixedOperationsDenyWholeAction(t *testing.T) {
	env := newKubeServiceEnv(t, false, 0, nil)
	seedPendingCPU(env.fake)
	env.fake.addDeployment(seedDeployment("faults", "scale-test", "busybox:1.36", 1, resourcesOf("10m", "50m", "16Mi", "32Mi")))

	// First operation is allowed; the second exceeds the CPU cap. The whole
	// action must be denied and neither write may happen.
	env.ingest("mixed", scaleAction("scale-test", 2), ProposedAction{
		Action: "patch cpu 50", Operation: OperationPatch, Namespace: "faults", Deployment: "pending-cpu",
		Params: &ActionParams{Container: "app", CPURequest: "50"},
	})
	res, err := env.svc.Approve(context.Background(), "mixed", "alice", "")
	if !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("error = %v, want ErrPolicyDenied", err)
	}
	if res.Action.State != string(StatePendingApproval) {
		t.Errorf("state = %q, want pending_approval", res.Action.State)
	}
	if env.fake.patchCalls != 0 {
		t.Errorf("patchCalls = %d, want 0 (no partial execution before policy decision)", env.fake.patchCalls)
	}
	denied, _ := PolicyDenied(err)
	joined := strings.Join(denied.Reasons, " | ")
	if !strings.Contains(joined, "patch_resources faults/pending-cpu:") || !strings.Contains(joined, "exceeds the maximum of 8 CPU") {
		t.Errorf("reasons = %q, want a patch_resources-prefixed reason", joined)
	}
	dep, _ := env.fake.GetDeployment(context.Background(), "faults", "scale-test")
	if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 1 {
		t.Errorf("scale-test replicas = %v, want unchanged 1", dep.Spec.Replicas)
	}
}

func TestKubernetesBackendFailsClosedWithoutPolicyEvaluator(t *testing.T) {
	store := NewMemoryStore()
	fake := newFakeKube()
	seedPendingCPU(fake)
	exec := NewKubernetesExecutor(fake, KubernetesConfig{VerifyTimeout: 100 * time.Millisecond, PollInterval: 10 * time.Millisecond}, discardLogger())
	m := NewMetrics()
	// Policy deliberately nil: the Kubernetes backend must refuse every write.
	svc := NewService(store, exec, m, ServiceConfig{Now: newFakeClock().Now}, discardLogger())
	msg, raw := structuredMessage(t, "no-policy", patchPendingCPU())
	if _, err := svc.Ingest(context.Background(), msg, raw, testMeta(0, 0)); err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	res, err := svc.Approve(context.Background(), "no-policy", "alice", "")
	if !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("error = %v, want ErrPolicyDenied", err)
	}
	denied, _ := PolicyDenied(err)
	if !strings.Contains(strings.Join(denied.Reasons, " "), "no remediation policy evaluator") {
		t.Errorf("reasons = %v, want missing-evaluator reason", denied.Reasons)
	}
	if res.Action.State != string(StatePendingApproval) {
		t.Errorf("state = %q, want pending_approval", res.Action.State)
	}
	if fake.patchCalls != 0 {
		t.Errorf("patchCalls = %d, want 0", fake.patchCalls)
	}
	events := auditForAction(t, store, "no-policy")
	if got, want := auditNames(events), []string{audit.EventProposed, audit.EventPendingApproval, audit.EventPolicyDenied}; !equalStrings(got, want) {
		t.Errorf("audit events = %v, want %v", got, want)
	}
	if got := testutil.ToFloat64(m.PolicyDeniedTotal); got != 1 {
		t.Errorf("policy_denied_total = %v, want 1", got)
	}
}

func TestSimulatedBackendDoesNotEvaluatePolicy(t *testing.T) {
	// Even if a policy evaluator is wired, the default simulated backend keeps
	// its historical behaviour: text-only suggestions execute (simulated) and
	// no policy_denied audit is written.
	store := NewMemoryStore()
	exec := newCountingExecutor()
	m := NewMetrics()
	svc := NewService(store, exec, m, ServiceConfig{
		Policy: newTestPolicy(t),
		Now:    newFakeClock().Now,
	}, discardLogger())
	msg, raw := structuredMessage(t, "sim-text", ProposedAction{Action: "Check the PVC storage class", Target: "pvc/faults/data-pvc"})
	if _, err := svc.Ingest(context.Background(), msg, raw, testMeta(0, 0)); err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	res, err := svc.Approve(context.Background(), "sim-text", "alice", "")
	if err != nil {
		t.Fatalf("Approve: %v", err)
	}
	if res.Outcome != OutcomeExecuted || res.Action.State != string(StateExecuted) {
		t.Fatalf("outcome/state = %q/%q, want executed", res.Outcome, res.Action.State)
	}
	if res.Action.Execution == nil || !res.Action.Execution.Simulated || res.Action.Execution.ExecutionMode != ExecutionModeSimulated {
		t.Errorf("execution = %+v, want simulated", res.Action.Execution)
	}
	if res.Action.Verification != nil {
		t.Errorf("Verification = %+v, want nil for simulated execution", res.Action.Verification)
	}
	if exec.calls.Load() != 1 {
		t.Errorf("executor calls = %d, want 1", exec.calls.Load())
	}
	events := auditForAction(t, store, "sim-text")
	if got, want := auditNames(events), []string{audit.EventProposed, audit.EventPendingApproval, audit.EventApproved, audit.EventExecuted}; !equalStrings(got, want) {
		t.Errorf("audit events = %v, want %v", got, want)
	}
	if got := testutil.ToFloat64(m.PolicyDeniedTotal); got != 0 {
		t.Errorf("policy_denied_total = %v, want 0", got)
	}
}

// --- policy gate: allow + verification --------------------------------------

func TestPolicyAllowedPatchExecutesVerified(t *testing.T) {
	env := newKubeServiceEnv(t, false, 0, nil)
	seedPendingCPU(env.fake)

	env.ingest("allow-patch", patchPendingCPU())
	res, err := env.svc.Approve(context.Background(), "allow-patch", "alice", "looks right")
	if err != nil {
		t.Fatalf("Approve: %v", err)
	}
	if res.Outcome != OutcomeExecuted || res.Action.State != string(StateExecuted) {
		t.Fatalf("outcome/state = %q/%q, want executed", res.Outcome, res.Action.State)
	}
	if res.Action.Execution == nil || res.Action.Execution.Simulated || res.Action.Execution.ExecutionMode != ExecutionModeKubernetes {
		t.Fatalf("execution = %+v, want non-simulated kubernetes", res.Action.Execution)
	}
	if res.Action.Verification == nil || !res.Action.Verification.Verified || res.Action.Verification.RollbackNeeded {
		t.Fatalf("verification = %+v, want verified", res.Action.Verification)
	}
	if res.Action.Verification.VerifiedAt == nil || res.Action.Verification.DurationMs < 0 {
		t.Errorf("verification timestamps/duration = %+v", res.Action.Verification)
	}
	for _, name := range []string{"deployment_observed_generation", "deployment_updated_replicas", "deployment_replicas", "deployment_available_replicas", "pods_running_ready"} {
		checkPassed(t, res.Action.Verification, name)
	}
	if checkByName(res.Action.Verification.Checks, "rollback_template_restored") != nil {
		t.Error("rollback_template_restored check present for a non-rollback operation")
	}
	if env.fake.patchCalls != 1 {
		t.Errorf("patchCalls = %d, want 1", env.fake.patchCalls)
	}

	// Audit: transition order is unchanged; Kubernetes fields are additive.
	events := env.auditEvents("allow-patch")
	if got, want := auditNames(events), []string{audit.EventProposed, audit.EventPendingApproval, audit.EventApproved, audit.EventExecuted}; !equalStrings(got, want) {
		t.Fatalf("audit events = %v, want %v", got, want)
	}
	approved := events[2]
	if approved.Detail["source"] != ApprovalSourceAPI || approved.Detail["note"] != "looks right" {
		t.Errorf("approved detail = %+v", approved.Detail)
	}
	if approved.Detail["execution_mode"] != ExecutionModeKubernetes {
		t.Errorf("approved detail execution_mode = %v", approved.Detail["execution_mode"])
	}
	policyDetail, ok := approved.Detail["policy"].(map[string]any)
	if !ok || policyDetail["allow"] != true {
		t.Errorf("approved detail policy = %+v", approved.Detail["policy"])
	}

	executed := events[3]
	if executed.Actor != audit.ActorExecutor || executed.FromState != string(StateApproved) || executed.ToState != string(StateExecuted) {
		t.Errorf("executed audit = %+v", executed)
	}
	if executed.Detail["execution_mode"] != ExecutionModeKubernetes {
		t.Errorf("executed execution_mode = %v", executed.Detail["execution_mode"])
	}
	if executed.Detail["simulated"] != nil {
		t.Errorf("executed simulated key = %v, want absent for real execution", executed.Detail["simulated"])
	}
	execPolicy, ok := executed.Detail["policy"].(map[string]any)
	if !ok || execPolicy["allow"] != true {
		t.Errorf("executed policy detail = %+v", executed.Detail["policy"])
	}
	verDetail, ok := executed.Detail["verification"].(map[string]any)
	if !ok || verDetail["verified"] != true || verDetail["rollback_needed"] != false {
		t.Errorf("executed verification detail = %+v", executed.Detail["verification"])
	}
	if executed.Detail["verification_verified"] != true {
		t.Errorf("executed verification_verified = %v", executed.Detail["verification_verified"])
	}
	if _, ok := executed.Detail["verification_duration_ms"]; !ok {
		t.Errorf("executed audit missing verification_duration_ms: %+v", executed.Detail)
	}
	if _, ok := executed.Detail["duration_ms"]; !ok {
		t.Errorf("executed audit missing duration_ms: %+v", executed.Detail)
	}
	mttr, ok := executed.Detail["mttr_seconds"].(float64)
	if !ok || mttr <= 0 {
		t.Errorf("executed audit mttr_seconds = %v, want positive float", executed.Detail["mttr_seconds"])
	}
	if _, ok := executed.Detail["action_created_at"]; !ok {
		t.Errorf("executed audit missing action_created_at: %+v", executed.Detail)
	}
	// MemoryStore keeps Go values while Postgres JSONB returns []any; accept both.
	switch ops := executed.Detail["operations"].(type) {
	case []string:
		if len(ops) != 1 || ops[0] != OperationPatch {
			t.Errorf("executed operations = %v, want [patch_resources]", ops)
		}
	case []any:
		if len(ops) != 1 || ops[0] != OperationPatch {
			t.Errorf("executed operations = %v, want [patch_resources]", ops)
		}
	default:
		t.Errorf("executed operations has type %T (%v), want [patch_resources]", executed.Detail["operations"], executed.Detail["operations"])
	}

	// Metrics: operation verified, verification + MTTR observed, not a rollback.
	wantMetric(t, "operations_total{patch_resources,verified}", testutil.ToFloat64(env.metrics.OperationsTotal.WithLabelValues(OperationPatch, OperationResultVerified)), 1)
	wantMetric(t, "policy_denied_total", testutil.ToFloat64(env.metrics.PolicyDeniedTotal), 0)
	wantMetric(t, "verification_failures_total", testutil.ToFloat64(env.metrics.VerificationFailures), 0)
	wantMetric(t, "rollbacks_total", testutil.ToFloat64(env.metrics.RollbacksTotal), 0)
	if got := testutil.ToFloat64(env.metrics.RollbackRate); got != 0 {
		t.Errorf("rollback_rate = %v, want 0", got)
	}
	// Histograms: verification and MTTR were observed once.
	if got := histogramCount(t, env.metrics, "edap_executor_verification_seconds"); got != 1 {
		t.Errorf("verification_seconds count = %d, want 1", got)
	}
	if got := histogramCount(t, env.metrics, "edap_executor_mttr_seconds"); got != 1 {
		t.Errorf("mttr_seconds count = %d, want 1", got)
	}

	// Idempotent re-approve does not re-execute or add audit rows.
	again, err := env.svc.Approve(context.Background(), "allow-patch", "alice", "")
	if err != nil || again.Outcome != OutcomeAlreadyExecuted || !again.Idempotent {
		t.Fatalf("second approve = %+v, %v; want already_executed", again, err)
	}
	if env.fake.patchCalls != 1 {
		t.Errorf("patchCalls after second approve = %d, want 1", env.fake.patchCalls)
	}
	if got := testutil.ToFloat64(env.metrics.OperationsTotal.WithLabelValues(OperationPatch, OperationResultVerified)); got != 1 {
		t.Errorf("operations_total after second approve = %v, want 1", got)
	}
	if got := len(env.auditEvents("allow-patch")); got != 4 {
		t.Errorf("audit rows after second approve = %d, want 4", got)
	}
}

// histogramCount reads the sample count of a histogram family from the registry.
func histogramCount(t *testing.T, m *Metrics, name string) uint64 {
	t.Helper()
	families, err := m.Registry.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, fam := range families {
		if fam.GetName() == name && len(fam.GetMetric()) > 0 {
			return fam.GetMetric()[0].GetHistogram().GetSampleCount()
		}
	}
	return 0
}

func histogramSum(t *testing.T, m *Metrics, name string) float64 {
	t.Helper()
	families, err := m.Registry.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, fam := range families {
		if fam.GetName() == name && len(fam.GetMetric()) > 0 {
			return fam.GetMetric()[0].GetHistogram().GetSampleSum()
		}
	}
	return 0
}

func TestVerificationFailurePersistsFailedWithRollbackNeeded(t *testing.T) {
	// converge=false: the write succeeds but the Deployment never becomes ready.
	env := newKubeServiceEnv(t, false, 120*time.Millisecond, nil)
	env.fake.noConverge = true
	seedPendingCPU(env.fake)

	env.ingest("verify-fail", patchPendingCPU())
	res, err := env.svc.Approve(context.Background(), "verify-fail", "alice", "")
	if err != nil {
		t.Fatalf("Approve: %v", err)
	}
	if res.Outcome != OutcomeFailed || res.Idempotent {
		t.Fatalf("outcome/idempotent = %q/%v, want failed/false", res.Outcome, res.Idempotent)
	}
	if res.Action.State != string(StateFailed) {
		t.Fatalf("state = %q, want failed (never silently executed)", res.Action.State)
	}
	if !strings.HasPrefix(res.Action.FailureReason, "verification failed:") {
		t.Errorf("failure_reason = %q, want verification failed prefix", res.Action.FailureReason)
	}
	if res.Action.ExecutedAt != nil || res.Action.FailedAt == nil {
		t.Errorf("executedAt/failedAt = %v/%v, want nil/set", res.Action.ExecutedAt, res.Action.FailedAt)
	}
	if res.Action.Execution == nil {
		t.Fatal("execution = nil, want the applied result retained on verification failure")
	}
	if res.Action.Execution.Verification == nil || res.Action.Execution.Verification.Verified {
		t.Errorf("execution.verification = %+v, want present and not verified", res.Action.Execution.Verification)
	}
	if res.Action.Verification == nil || res.Action.Verification.Verified || !res.Action.Verification.RollbackNeeded {
		t.Fatalf("record verification = %+v, want verified=false rollback_needed=true", res.Action.Verification)
	}
	if res.Action.Verification.DurationMs < 100 {
		t.Errorf("verification duration = %dms, want >= ~120ms", res.Action.Verification.DurationMs)
	}

	events := env.auditEvents("verify-fail")
	if got, want := auditNames(events), []string{audit.EventProposed, audit.EventPendingApproval, audit.EventApproved, audit.EventFailed}; !equalStrings(got, want) {
		t.Fatalf("audit events = %v, want %v (must be failed, not executed)", got, want)
	}
	failed := events[3]
	if failed.Actor != audit.ActorExecutor || failed.FromState != string(StateApproved) || failed.ToState != string(StateFailed) {
		t.Errorf("failed audit = %+v", failed)
	}
	if !strings.Contains(failed.Detail["error"].(string), "verification failed") {
		t.Errorf("failed audit error = %v", failed.Detail["error"])
	}
	if failed.Detail["execution_mode"] != ExecutionModeKubernetes || failed.Detail["rollback_needed"] != true {
		t.Errorf("failed audit detail = %+v", failed.Detail)
	}
	verDetail, ok := failed.Detail["verification"].(map[string]any)
	if !ok || verDetail["verified"] != false || verDetail["rollback_needed"] != true {
		t.Errorf("failed audit verification = %+v", failed.Detail["verification"])
	}
	if _, ok := failed.Detail["mttr_seconds"]; ok {
		t.Error("failed audit has mttr_seconds; MTTR must only be observed for verified executions")
	}

	wantMetric(t, "executions_total{failed}", testutil.ToFloat64(env.metrics.ExecutionsTotal.WithLabelValues("failed")), 1)
	wantMetric(t, "executions_total{executed}", testutil.ToFloat64(env.metrics.ExecutionsTotal.WithLabelValues("executed")), 0)
	wantMetric(t, "operations_total{patch_resources,verification_failed}", testutil.ToFloat64(env.metrics.OperationsTotal.WithLabelValues(OperationPatch, OperationResultVerificationFailed)), 1)
	wantMetric(t, "operations_total{patch_resources,verified}", testutil.ToFloat64(env.metrics.OperationsTotal.WithLabelValues(OperationPatch, OperationResultVerified)), 0)
	wantMetric(t, "verification_failures_total", testutil.ToFloat64(env.metrics.VerificationFailures), 1)
	wantMetric(t, "rollbacks_total", testutil.ToFloat64(env.metrics.RollbacksTotal), 0)
	if got := histogramCount(t, env.metrics, "edap_executor_verification_seconds"); got != 1 {
		t.Errorf("verification_seconds count = %d, want 1 (failure duration still observed)", got)
	}
	if got := histogramCount(t, env.metrics, "edap_executor_mttr_seconds"); got != 0 {
		t.Errorf("mttr_seconds count = %d, want 0 on failed verification", got)
	}

	// failed is terminal: a repeated approve does not retry the write.
	again, err := env.svc.Approve(context.Background(), "verify-fail", "alice", "")
	if err != nil || again.Outcome != OutcomeAlreadyFailed || !again.Idempotent {
		t.Fatalf("second approve = %+v, %v; want already_failed", again, err)
	}
	if env.fake.patchCalls != 1 {
		t.Errorf("patchCalls after re-approve = %d, want 1 (failed is terminal)", env.fake.patchCalls)
	}
}

func TestAutoApprovePolicyDeniedParksPending(t *testing.T) {
	env := newKubeServiceEnv(t, true, 0, nil)
	seedPendingCPU(env.fake)

	res := env.ingest("auto-deny", scaleAction("pending-cpu", 5))
	if res.Action.State != string(StatePendingApproval) {
		t.Fatalf("state = %q, want pending_approval (auto-approve must not bypass OPA)", res.Action.State)
	}
	if res.Action.AutoApproved || res.Action.ApprovalSource != "" || res.Action.DecidedBy != "" {
		t.Errorf("auto/approval fields = %v/%q/%q, want false/empty/empty", res.Action.AutoApproved, res.Action.ApprovalSource, res.Action.DecidedBy)
	}
	if env.fake.patchCalls != 0 {
		t.Errorf("patchCalls = %d, want 0", env.fake.patchCalls)
	}
	events := env.auditEvents("auto-deny")
	if got, want := auditNames(events), []string{audit.EventProposed, audit.EventPolicyDenied, audit.EventPendingApproval}; !equalStrings(got, want) {
		t.Fatalf("audit events = %v, want %v", got, want)
	}
	if events[1].FromState != string(StateProposed) || events[1].ToState != string(StateProposed) {
		t.Errorf("auto policy_denied state = %s->%s, want proposed->proposed", events[1].FromState, events[1].ToState)
	}
	if events[2].Detail["policy_denied"] != true {
		t.Errorf("pending transition detail = %+v, want policy_denied=true", events[2].Detail)
	}
	wantMetric(t, "policy_denied_total", testutil.ToFloat64(env.metrics.PolicyDeniedTotal), 1)
	wantMetric(t, "executions_total{executed}", testutil.ToFloat64(env.metrics.ExecutionsTotal.WithLabelValues("executed")), 0)

	// A human approve is denied again; reject closes it.
	if _, err := env.svc.Approve(context.Background(), "auto-deny", "alice", ""); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("Approve after auto-denial error = %v, want ErrPolicyDenied", err)
	}
	if env.fake.patchCalls != 0 {
		t.Errorf("patchCalls after approve = %d, want 0", env.fake.patchCalls)
	}
	rej, err := env.svc.Reject(context.Background(), "auto-deny", "bob", "policy said no")
	if err != nil || rej.Action.State != string(StateRejected) {
		t.Fatalf("Reject = %+v, %v; want rejected", rej, err)
	}
}

func TestAutoApproveAllowedExecutesVerified(t *testing.T) {
	env := newKubeServiceEnv(t, true, 0, nil)
	seedPendingCPU(env.fake)

	res := env.ingest("auto-allow", patchPendingCPU())
	if res.Action.State != string(StateExecuted) {
		t.Fatalf("state = %q, want executed", res.Action.State)
	}
	if !res.Action.AutoApproved || res.Action.ApprovalSource != ApprovalSourceAuto {
		t.Errorf("auto/source = %v/%q", res.Action.AutoApproved, res.Action.ApprovalSource)
	}
	if res.Action.Verification == nil || !res.Action.Verification.Verified {
		t.Errorf("verification = %+v, want verified", res.Action.Verification)
	}
	events := env.auditEvents("auto-allow")
	if got, want := auditNames(events), []string{audit.EventProposed, audit.EventApproved, audit.EventExecuted}; !equalStrings(got, want) {
		t.Fatalf("audit events = %v, want %v", got, want)
	}
	if got := testutil.ToFloat64(env.metrics.PolicyDeniedTotal); got != 0 {
		t.Errorf("policy_denied_total = %v, want 0", got)
	}
}

func TestRollbackExecutedAndCounted(t *testing.T) {
	env := newKubeServiceEnv(t, false, 0, nil)
	f, _ := rollbackFixture(t)
	env.fake = f
	env.exec = NewKubernetesExecutor(f, KubernetesConfig{VerifyTimeout: 300 * time.Millisecond, PollInterval: 10 * time.Millisecond}, discardLogger())
	env.svc = NewService(env.store, env.exec, env.metrics, ServiceConfig{Policy: newTestPolicy(t), Now: env.clock.Now}, discardLogger())

	env.ingest("rollback-ok", rollbackAction("rollback-test", nil))
	res, err := env.svc.Approve(context.Background(), "rollback-ok", "alice", "")
	if err != nil {
		t.Fatalf("Approve: %v", err)
	}
	if res.Outcome != OutcomeExecuted || res.Action.Verification == nil || !res.Action.Verification.Verified {
		t.Fatalf("outcome/verification = %q/%+v", res.Outcome, res.Action.Verification)
	}
	checkPassed(t, res.Action.Verification, "rollback_template_restored")
	wantMetric(t, "operations_total{rollback_deployment,verified}", testutil.ToFloat64(env.metrics.OperationsTotal.WithLabelValues(OperationRollback, OperationResultVerified)), 1)
	wantMetric(t, "rollbacks_total", testutil.ToFloat64(env.metrics.RollbacksTotal), 1)
	if got := testutil.ToFloat64(env.metrics.RollbackRate); got != 1 {
		t.Errorf("rollback_rate = %v, want 1", got)
	}
	executed := env.auditEvents("rollback-ok")[3]
	if executed.Detail["rollback"] != true {
		t.Errorf("executed audit rollback = %v, want true", executed.Detail["rollback"])
	}
}

func TestVerificationFailureRollbackNotCountedAsRollback(t *testing.T) {
	// A rollback that fails verification must not increment rollbacks_total or
	// rollback_rate: it is reported as verification_failed instead.
	env := newKubeServiceEnv(t, false, 120*time.Millisecond, nil)
	f, _ := rollbackFixture(t)
	f.noConverge = true
	env.fake = f
	env.exec = NewKubernetesExecutor(f, KubernetesConfig{VerifyTimeout: 120 * time.Millisecond, PollInterval: 10 * time.Millisecond}, discardLogger())
	env.svc = NewService(env.store, env.exec, env.metrics, ServiceConfig{Policy: newTestPolicy(t), Now: env.clock.Now}, discardLogger())

	env.ingest("rollback-fail", rollbackAction("rollback-test", nil))
	res, err := env.svc.Approve(context.Background(), "rollback-fail", "alice", "")
	if err != nil {
		t.Fatalf("Approve: %v", err)
	}
	if res.Outcome != OutcomeFailed || res.Action.Verification == nil || res.Action.Verification.Verified || !res.Action.Verification.RollbackNeeded {
		t.Fatalf("outcome/verification = %q/%+v, want failed + rollback_needed", res.Outcome, res.Action.Verification)
	}
	wantMetric(t, "rollbacks_total", testutil.ToFloat64(env.metrics.RollbacksTotal), 0)
	if got := testutil.ToFloat64(env.metrics.RollbackRate); got != 0 {
		t.Errorf("rollback_rate = %v, want 0", got)
	}
	wantMetric(t, "operations_total{rollback_deployment,verification_failed}", testutil.ToFloat64(env.metrics.OperationsTotal.WithLabelValues(OperationRollback, OperationResultVerificationFailed)), 1)
}

func TestMetricsRollbackRateOverMixedOperations(t *testing.T) {
	env := newKubeServiceEnv(t, false, 0, nil)
	seedPendingCPU(env.fake)
	env.fake.addDeployment(seedDeployment("faults", "scale-test", "busybox:1.36", 1, resourcesOf("10m", "50m", "16Mi", "32Mi")))
	rf, _ := rollbackFixture(t)
	for k, v := range rf.deployments {
		env.fake.deployments[k] = v.DeepCopy()
	}
	for k, v := range rf.replicasets {
		env.fake.replicasets[k] = append(env.fake.replicasets[k], v...)
	}

	// 2 verified non-rollback operations first: rollback_rate stays 0.
	for i, act := range []ProposedAction{patchPendingCPU(), scaleAction("scale-test", 2)} {
		id := "mix-" + string(rune('a'+i))
		env.ingest(id, act)
		if res, err := env.svc.Approve(context.Background(), id, "alice", ""); err != nil || res.Outcome != OutcomeExecuted {
			t.Fatalf("Approve %s = %+v, %v", id, res, err)
		}
	}
	if got := testutil.ToFloat64(env.metrics.RollbackRate); got != 0 {
		t.Errorf("rollback_rate after 2 non-rollback ops = %v, want 0", got)
	}
	env.ingest("mix-rb", rollbackAction("rollback-test", nil))
	if res, err := env.svc.Approve(context.Background(), "mix-rb", "alice", ""); err != nil || res.Outcome != OutcomeExecuted {
		t.Fatalf("Approve rollback = %+v, %v", res, err)
	}
	wantMetric(t, "rollbacks_total", testutil.ToFloat64(env.metrics.RollbacksTotal), 1)
	if got := testutil.ToFloat64(env.metrics.RollbackRate); got < 0.333 || got > 0.334 {
		t.Errorf("rollback_rate after 1 rollback / 3 verified ops = %v, want ~0.3333", got)
	}
}
