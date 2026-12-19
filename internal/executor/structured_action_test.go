package executor

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

// structuredActionJSON mirrors the schemas/action.json fields for a pending-cpu
// patch_resources action (the shape the Python agent emits / the scripts
// produce).
const structuredActionJSON = `{
  "schema_version": "1.0",
  "action_id": "structured-1",
  "incident_id": "incident-structured-1",
  "incident_type": "pod_pending",
  "fingerprint": "fp-1",
  "status": "proposed",
  "requires_approval": true,
  "diagnosis": {
    "status": "diagnosed",
    "root_cause": "Deployment faults/pending-cpu requests 100 CPU and cannot be scheduled",
    "confidence": 0.95,
    "evidence": [{"source": "kubectl describe pod", "detail": "0/2 nodes are available: Insufficient cpu"}],
    "actions": [{
      "action": "Patch pending-cpu CPU request/limit to 2 cores",
      "target": "deployment/faults/pending-cpu",
      "reason": "100-core request is unschedulable",
      "requires_approval": true,
      "operation": "patch_resources",
      "namespace": "faults",
      "deployment": "pending-cpu",
      "params": {"container": "app", "cpu_request": "2", "cpu_limit": "2"}
    }],
    "requires_approval": true,
    "summary": "structured remediation proposal"
  },
  "agent": {"model": "test", "prompt_version": "v1", "steps": 1, "tool_calls": 0, "tools": []},
  "created_at": "2026-12-19T14:00:00Z"
}`

func TestStructuredActionParses(t *testing.T) {
	msg, err := ParseActionMessage([]byte(structuredActionJSON))
	if err != nil {
		t.Fatalf("ParseActionMessage: %v", err)
	}
	actions := msg.ProposedActions()
	if len(actions) != 1 {
		t.Fatalf("proposed actions = %d, want 1", len(actions))
	}
	a := actions[0]
	if !a.Structured() || a.Operation != OperationPatch || a.Namespace != "faults" || a.Deployment != "pending-cpu" {
		t.Errorf("structured target fields = %+v", a)
	}
	if a.Params == nil || a.Params.CPURequest != "2" || a.Params.CPULimit != "2" || a.Params.Container != "app" {
		t.Errorf("params = %+v", a.Params)
	}
	if a.Params.Replicas != nil || a.Params.ToRevision != nil {
		t.Errorf("unexpected replicas/to_revision set: %+v", a.Params)
	}
	pm := a.ParamsMap()
	if pm["container"] != "app" || pm["cpu_request"] != "2" || pm["cpu_limit"] != "2" {
		t.Errorf("ParamsMap = %v", pm)
	}
	if _, ok := pm["replicas"]; ok {
		t.Errorf("ParamsMap includes replicas for a patch action: %v", pm)
	}
}

func TestStructuredActionOptionalFields(t *testing.T) {
	// A legacy text-only action still parses and validates; every structured
	// field is optional and absent from ParamsMap.
	raw := strings.Replace(structuredActionJSON, `"requires_approval": true,
      "operation": "patch_resources",
      "namespace": "faults",
      "deployment": "pending-cpu",
      "params": {"container": "app", "cpu_request": "2", "cpu_limit": "2"}`, `"requires_approval": true`, 1)
	if raw == structuredActionJSON {
		t.Fatal("test setup: failed to strip structured fields")
	}
	msg, err := ParseActionMessage([]byte(raw))
	if err != nil {
		t.Fatalf("ParseActionMessage(text-only): %v", err)
	}
	a := msg.ProposedActions()[0]
	if a.Structured() {
		t.Errorf("text-only action reported Structured()=true: %+v", a)
	}
	if pm := a.ParamsMap(); len(pm) != 0 {
		t.Errorf("ParamsMap for text-only = %v, want empty", pm)
	}
}

func TestStructuredActionLenientParsingForPolicyDecisions(t *testing.T) {
	// Unknown operations, missing targets and out-of-range parameters must
	// PARSE (so the OPA policy can deny them with 403 + policy_denied audit)
	// rather than being dead-lettered as poison. The executor validates only
	// the contract shape; the policy is the authorization authority.
	withAction := func(action map[string]any) ActionMessage {
		diag := map[string]any{
			"status": "diagnosed", "root_cause": "rc", "confidence": 0.9,
			"evidence": []any{map[string]any{"source": "s", "detail": "d"}},
			"actions":  []any{action}, "requires_approval": true,
		}
		raw := map[string]any{
			"schema_version": "1.0", "action_id": "lenient", "incident_id": "i", "status": "proposed",
			"requires_approval": true, "diagnosis": diag,
			"agent":      map[string]any{"model": "m", "prompt_version": "p", "steps": 0, "tool_calls": 0, "tools": []any{}},
			"created_at": "2026-12-19T14:00:00Z",
		}
		encoded, err := json.Marshal(raw)
		if err != nil {
			t.Fatalf("marshal lenient action: %v", err)
		}
		parsed, err := ParseActionMessage(encoded)
		if err != nil {
			t.Fatalf("ParseActionMessage rejected a policy-denyable action: %v", err)
		}
		return parsed
	}

	cases := []struct {
		name   string
		action map[string]any
	}{
		{
			name:   "unknown operation",
			action: map[string]any{"action": "delete it", "operation": "delete_deployment", "namespace": "faults", "deployment": "pending-cpu"},
		},
		{
			name:   "missing target",
			action: map[string]any{"action": "scale", "operation": "scale_deployment", "params": map[string]any{"replicas": 5}},
		},
		{
			name:   "out of range replicas",
			action: map[string]any{"action": "scale", "operation": "scale_deployment", "namespace": "faults", "deployment": "pending-cpu", "params": map[string]any{"replicas": 5}},
		},
		{
			name:   "excessive cpu",
			action: map[string]any{"action": "patch", "operation": "patch_resources", "namespace": "faults", "deployment": "pending-cpu", "params": map[string]any{"cpu_request": "50"}},
		},
		{
			name:   "empty operation",
			action: map[string]any{"action": "advice only"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			msg := withAction(tc.action)
			if len(msg.ProposedActions()) != 1 {
				t.Fatalf("proposed actions = %d, want 1", len(msg.ProposedActions()))
			}
		})
	}
}

func TestStructuredActionWrongTypeIsRejected(t *testing.T) {
	// JSON types are still enforced: replicas must be an integer, params must
	// be an object. A malformed message is a poison record (DLQ), not a policy
	// denial.
	for _, mutate := range []struct {
		name string
		from string
		to   string
	}{
		{"replicas string", `"params": {"container": "app", "cpu_request": "2", "cpu_limit": "2"}`, `"params": {"replicas": "two"}`},
		{"params array", `"params": {"container": "app", "cpu_request": "2", "cpu_limit": "2"}`, `"params": [1, 2]`},
		{"cpu_request number", `"params": {"container": "app", "cpu_request": "2", "cpu_limit": "2"}`, `"params": {"cpu_request": 2}`},
	} {
		t.Run(mutate.name, func(t *testing.T) {
			raw := strings.Replace(structuredActionJSON, mutate.from, mutate.to, 1)
			if raw == structuredActionJSON {
				t.Fatal("test setup: mutation did not apply")
			}
			if _, err := ParseActionMessage([]byte(raw)); err == nil {
				t.Fatal("ParseActionMessage accepted a malformed structured action; want error (poison -> DLQ)")
			}
		})
	}
}

func TestProposedActionParamsMapAndClone(t *testing.T) {
	rev := 3
	reps := 2
	a := ProposedAction{
		Action: "x", Operation: OperationRollback, Namespace: "faults", Deployment: "d",
		Params: &ActionParams{Replicas: &reps, ToRevision: &rev, Container: "app", CPURequest: "1", CPULimit: "2", MemoryRequest: "64Mi", MemoryLimit: "128Mi"},
	}
	pm := a.ParamsMap()
	want := map[string]any{
		"replicas": 2, "to_revision": 3, "container": "app",
		"cpu_request": "1", "cpu_limit": "2", "memory_request": "64Mi", "memory_limit": "128Mi",
	}
	if len(pm) != len(want) {
		t.Fatalf("ParamsMap = %v, want %v", pm, want)
	}
	for k, v := range want {
		if pm[k] != v {
			t.Errorf("ParamsMap[%q] = %v, want %v", k, pm[k], v)
		}
	}

	// clone deep-copies parameter pointers: mutating the clone must not change
	// the original (MemoryStore isolation relies on this).
	clone := a.clone()
	*clone.Params.Replicas = 99
	*clone.Params.ToRevision = 42
	clone.Params.CPURequest = "7"
	if *a.Params.Replicas != 2 || *a.Params.ToRevision != 3 || a.Params.CPURequest != "1" {
		t.Errorf("clone shared params with original: %+v", a.Params)
	}

	// A ProposedAction with zero Params is valid for rollback/scale parsing and
	// ParamsMap returns an empty map (never nil).
	b := ProposedAction{Action: "x", Operation: OperationRollback, Namespace: "faults", Deployment: "d"}
	if pm := b.ParamsMap(); pm == nil || len(pm) != 0 {
		t.Errorf("nil-params ParamsMap = %v, want empty non-nil", pm)
	}
}

func TestSimulatedExecutorRecordsStructuredOperationMetadata(t *testing.T) {
	// The default simulated backend stays a no-op, but its steps carry the
	// structured operation/target so operators and metrics can see what was
	// proposed (and that it was only simulated).
	msg, _ := structuredMessage(t, "sim-structured", patchPendingCPU())
	rec := ActionRecord{
		ActionID: msg.ActionID, IncidentID: msg.IncidentID,
		ProposedActions: msg.ProposedActions(),
		Message:         mustJSON(t, msg),
	}
	res, err := NewSimulatedExecutor().Execute(context.Background(), rec)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.ExecutionMode != ExecutionModeSimulated || !res.Simulated {
		t.Errorf("mode/simulated = %q/%v", res.ExecutionMode, res.Simulated)
	}
	if res.Verification != nil {
		t.Errorf("simulated execution has verification: %+v", res.Verification)
	}
	step := res.Actions[0]
	if step.Operation != OperationPatch || step.Namespace != "faults" || step.Deployment != "pending-cpu" {
		t.Errorf("step metadata = %+v", step)
	}
	if !strings.Contains(step.Result, "simulated: would apply") || !strings.Contains(step.Result, "no change was made") {
		t.Errorf("step result = %q", step.Result)
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return raw
}
