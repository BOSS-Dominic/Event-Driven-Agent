package policy

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// policyPath points at the real Rego file evaluated by OPA. The tests below
// load deploy/policies/remediation.rego through the same code path the executor
// uses: these are real OPA/Rego decisions, not a Go re-implementation.
func policyPath(t *testing.T) string {
	t.Helper()
	p := filepath.Join("..", "..", "deploy", "policies", "remediation.rego")
	if _, err := os.Stat(p); err != nil {
		t.Fatalf("policy file not found at %s: %v", p, err)
	}
	return p
}

func newTestEvaluator(t *testing.T, namespaces []string) *Evaluator {
	t.Helper()
	e, err := NewEvaluator(policyPath(t), namespaces, nil)
	if err != nil {
		t.Fatalf("NewEvaluator: %v", err)
	}
	return e
}

func TestPolicySourceIsRealRego(t *testing.T) {
	raw, err := os.ReadFile(policyPath(t))
	if err != nil {
		t.Fatalf("read policy: %v", err)
	}
	text := string(raw)
	for _, want := range []string{"package edap.remediation", "default_limits", "allowed_namespaces", "units.parse", "units.parse_bytes"} {
		if !strings.Contains(text, want) {
			t.Errorf("policy source is missing %q", want)
		}
	}
}

func TestPolicyDecisions(t *testing.T) {
	ev := newTestEvaluator(t, []string{"faults"})
	ctx := context.Background()

	tests := []struct {
		name        string
		req         Request
		wantAllow   bool
		wantReasons []string // substrings that must appear in the denial reasons
	}{
		// ---- allowed operations ----
		{
			name: "patch cpu request and limit on pending-cpu",
			req: Request{Operation: "patch_resources", Namespace: "faults", Deployment: "pending-cpu",
				Params: map[string]any{"container": "app", "cpu_request": "2", "cpu_limit": "2"}},
			wantAllow: true,
		},
		{
			name: "patch cpu request only with milli quantity",
			req: Request{Operation: "patch_resources", Namespace: "faults", Deployment: "pending-cpu",
				Params: map[string]any{"cpu_request": "500m"}},
			wantAllow: true,
		},
		{
			name: "patch memory request and limit",
			req: Request{Operation: "patch_resources", Namespace: "faults", Deployment: "pending-cpu",
				Params: map[string]any{"container": "app", "memory_request": "512Mi", "memory_limit": "1Gi"}},
			wantAllow: true,
		},
		{
			name: "patch at exact cpu cap and memory cap",
			req: Request{Operation: "patch_resources", Namespace: "faults", Deployment: "pending-cpu",
				Params: map[string]any{"cpu_request": "8", "memory_request": "8Gi"}},
			wantAllow: true,
		},
		{
			name: "patch memory at 8192Mi equals 8Gi cap",
			req: Request{Operation: "patch_resources", Namespace: "faults", Deployment: "pending-cpu",
				Params: map[string]any{"memory_request": "8192Mi"}},
			wantAllow: true,
		},
		{
			name: "patch request below limit",
			req: Request{Operation: "patch_resources", Namespace: "faults", Deployment: "pending-cpu",
				Params: map[string]any{"cpu_request": "1", "cpu_limit": "2", "memory_request": "1Gi", "memory_limit": "2Gi"}},
			wantAllow: true,
		},
		{
			name:      "scale to zero",
			req:       Request{Operation: "scale_deployment", Namespace: "faults", Deployment: "scale-test", Params: map[string]any{"replicas": 0}},
			wantAllow: true,
		},
		{
			name:      "scale to three (cap)",
			req:       Request{Operation: "scale_deployment", Namespace: "faults", Deployment: "scale-test", Params: map[string]any{"replicas": 3}},
			wantAllow: true,
		},
		{
			name:      "rollback previous revision",
			req:       Request{Operation: "rollback_deployment", Namespace: "faults", Deployment: "rollback-test", Params: map[string]any{}},
			wantAllow: true,
		},
		{
			name:      "rollback explicit revision",
			req:       Request{Operation: "rollback_deployment", Namespace: "faults", Deployment: "rollback-test", Params: map[string]any{"to_revision": 1}},
			wantAllow: true,
		},

		// ---- namespace ----
		{
			name:        "deny kube-system",
			req:         Request{Operation: "scale_deployment", Namespace: "kube-system", Deployment: "coredns", Params: map[string]any{"replicas": 1}},
			wantReasons: []string{`namespace "kube-system" is not allowed`},
		},
		{
			name:        "deny monitoring",
			req:         Request{Operation: "patch_resources", Namespace: "monitoring", Deployment: "prometheus", Params: map[string]any{"cpu_request": "1"}},
			wantReasons: []string{`namespace "monitoring" is not allowed`},
		},
		{
			name:        "deny default namespace",
			req:         Request{Operation: "scale_deployment", Namespace: "default", Deployment: "x", Params: map[string]any{"replicas": 1}},
			wantReasons: []string{`namespace "default" is not allowed`},
		},
		{
			name:        "deny empty namespace",
			req:         Request{Operation: "scale_deployment", Namespace: "", Deployment: "x", Params: map[string]any{"replicas": 1}},
			wantReasons: []string{"namespace is required"},
		},

		// ---- operation ----
		{
			name:        "deny unknown operation",
			req:         Request{Operation: "delete_deployment", Namespace: "faults", Deployment: "pending-cpu"},
			wantReasons: []string{`operation "delete_deployment" is not allowed`},
		},
		{
			name:        "deny empty operation",
			req:         Request{Operation: "", Namespace: "faults", Deployment: "pending-cpu"},
			wantReasons: []string{`operation "" is not allowed`},
		},
		{
			name:        "deny missing target",
			req:         Request{Operation: "scale_deployment", Namespace: "faults", Deployment: "", Params: map[string]any{"replicas": 1}},
			wantReasons: []string{"deployment is required"},
		},
		{
			name:        "deny invalid deployment name",
			req:         Request{Operation: "scale_deployment", Namespace: "faults", Deployment: "Pending_CPU", Params: map[string]any{"replicas": 1}},
			wantReasons: []string{"not a valid DNS-1123 label"},
		},

		// ---- replicas ----
		{
			name:        "deny scale above cap",
			req:         Request{Operation: "scale_deployment", Namespace: "faults", Deployment: "scale-test", Params: map[string]any{"replicas": 5}},
			wantReasons: []string{"params.replicas 5 exceeds the maximum of 3"},
		},
		{
			name:        "deny negative replicas",
			req:         Request{Operation: "scale_deployment", Namespace: "faults", Deployment: "scale-test", Params: map[string]any{"replicas": -1}},
			wantReasons: []string{"below the minimum of 0"},
		},
		{
			name:        "deny missing replicas",
			req:         Request{Operation: "scale_deployment", Namespace: "faults", Deployment: "scale-test", Params: map[string]any{}},
			wantReasons: []string{"requires params.replicas"},
		},
		{
			name:        "deny fractional replicas",
			req:         Request{Operation: "scale_deployment", Namespace: "faults", Deployment: "scale-test", Params: map[string]any{"replicas": 2.5}},
			wantReasons: []string{"params.replicas must be an integer"},
		},
		{
			name:        "deny non-numeric replicas",
			req:         Request{Operation: "scale_deployment", Namespace: "faults", Deployment: "scale-test", Params: map[string]any{"replicas": "5"}},
			wantReasons: []string{"params.replicas must be an integer"},
		},

		// ---- resource caps ----
		{
			name:        "deny cpu request above 8",
			req:         Request{Operation: "patch_resources", Namespace: "faults", Deployment: "pending-cpu", Params: map[string]any{"cpu_request": "9"}},
			wantReasons: []string{`params.cpu_request "9" exceeds the maximum of 8 CPU`},
		},
		{
			name:        "deny cpu request 8.5",
			req:         Request{Operation: "patch_resources", Namespace: "faults", Deployment: "pending-cpu", Params: map[string]any{"cpu_request": "8500m"}},
			wantReasons: []string{"exceeds the maximum of 8 CPU"},
		},
		{
			name:        "deny cpu limit above 8",
			req:         Request{Operation: "patch_resources", Namespace: "faults", Deployment: "pending-cpu", Params: map[string]any{"cpu_limit": "9"}},
			wantReasons: []string{`params.cpu_limit "9" exceeds the maximum of 8 CPU`},
		},
		{
			name:        "deny memory request above 8Gi",
			req:         Request{Operation: "patch_resources", Namespace: "faults", Deployment: "pending-cpu", Params: map[string]any{"memory_request": "9Gi"}},
			wantReasons: []string{`params.memory_request "9Gi" exceeds`},
		},
		{
			name:        "deny memory limit above 8Gi",
			req:         Request{Operation: "patch_resources", Namespace: "faults", Deployment: "pending-cpu", Params: map[string]any{"memory_limit": "9Gi"}},
			wantReasons: []string{`params.memory_limit "9Gi" exceeds`},
		},
		{
			name:        "deny invalid cpu quantity",
			req:         Request{Operation: "patch_resources", Namespace: "faults", Deployment: "pending-cpu", Params: map[string]any{"cpu_request": "abc"}},
			wantReasons: []string{`params.cpu_request "abc" is not a valid cpu quantity`},
		},
		{
			name:        "deny invalid memory quantity",
			req:         Request{Operation: "patch_resources", Namespace: "faults", Deployment: "pending-cpu", Params: map[string]any{"memory_request": "12XB"}},
			wantReasons: []string{`params.memory_request "12XB" is not a valid memory quantity`},
		},
		{
			name:        "deny negative cpu quantity",
			req:         Request{Operation: "patch_resources", Namespace: "faults", Deployment: "pending-cpu", Params: map[string]any{"cpu_request": "-1"}},
			wantReasons: []string{"not a valid cpu quantity"},
		},
		{
			name:        "deny non-string quantity",
			req:         Request{Operation: "patch_resources", Namespace: "faults", Deployment: "pending-cpu", Params: map[string]any{"cpu_request": 2}},
			wantReasons: []string{"params.cpu_request must be a Kubernetes quantity string"},
		},
		{
			name:        "deny cpu request above limit",
			req:         Request{Operation: "patch_resources", Namespace: "faults", Deployment: "pending-cpu", Params: map[string]any{"cpu_request": "4", "cpu_limit": "2"}},
			wantReasons: []string{`params.cpu_request "4" must not exceed params.cpu_limit "2"`},
		},
		{
			name:        "deny memory request above limit",
			req:         Request{Operation: "patch_resources", Namespace: "faults", Deployment: "pending-cpu", Params: map[string]any{"memory_request": "2Gi", "memory_limit": "1Gi"}},
			wantReasons: []string{`params.memory_request "2Gi" must not exceed params.memory_limit "1Gi"`},
		},
		{
			name:        "deny patch without any resource field",
			req:         Request{Operation: "patch_resources", Namespace: "faults", Deployment: "pending-cpu", Params: map[string]any{"container": "app"}},
			wantReasons: []string{"requires at least one of cpu_request, cpu_limit, memory_request, memory_limit"},
		},
		{
			name:        "deny invalid container name",
			req:         Request{Operation: "patch_resources", Namespace: "faults", Deployment: "pending-cpu", Params: map[string]any{"container": "App_1", "cpu_request": "1"}},
			wantReasons: []string{`params.container "App_1" is not a valid DNS-1123 label`},
		},

		// ---- rollback revision ----
		{
			name:        "deny rollback revision zero",
			req:         Request{Operation: "rollback_deployment", Namespace: "faults", Deployment: "rollback-test", Params: map[string]any{"to_revision": 0}},
			wantReasons: []string{"params.to_revision 0 must be >= 1"},
		},
		{
			name:        "deny rollback revision non-integer",
			req:         Request{Operation: "rollback_deployment", Namespace: "faults", Deployment: "rollback-test", Params: map[string]any{"to_revision": 1.5}},
			wantReasons: []string{"params.to_revision must be an integer >= 1"},
		},
		{
			name:        "deny multiple violations at once",
			req:         Request{Operation: "scale_deployment", Namespace: "kube-system", Deployment: "", Params: map[string]any{"replicas": 9}},
			wantReasons: []string{"namespace", "deployment is required", "exceeds the maximum"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ev.Evaluate(ctx, tc.req)
			if err != nil {
				t.Fatalf("Evaluate: %v", err)
			}
			if got.Allow != tc.wantAllow {
				t.Fatalf("Allow = %v, want %v (reasons: %v)", got.Allow, tc.wantAllow, got.Reasons)
			}
			if got.Policy != PolicyName {
				t.Errorf("Policy = %q, want %q", got.Policy, PolicyName)
			}
			if tc.wantAllow {
				if len(got.Reasons) != 0 {
					t.Errorf("allowed decision has reasons: %v", got.Reasons)
				}
				return
			}
			if len(got.Reasons) == 0 {
				t.Fatal("denied decision has no reasons")
			}
			joined := strings.Join(got.Reasons, " | ")
			for _, want := range tc.wantReasons {
				if !strings.Contains(joined, want) {
					t.Errorf("reasons %q do not contain %q", joined, want)
				}
			}
		})
	}
}

func TestAllowedNamespacesConfigurable(t *testing.T) {
	ev := newTestEvaluator(t, []string{"faults", "staging"})
	ctx := context.Background()

	req := Request{Operation: "scale_deployment", Namespace: "staging", Deployment: "api", Params: map[string]any{"replicas": 2}}
	got, err := ev.Evaluate(ctx, req)
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if !got.Allow {
		t.Fatalf("staging should be allowed with allowed_namespaces=[faults staging]: %v", got.Reasons)
	}

	req.Namespace = "monitoring"
	got, err = ev.Evaluate(ctx, req)
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if got.Allow {
		t.Fatal("monitoring must stay denied even when staging is allowed")
	}
}

func TestDefaultNamespaceIsFaults(t *testing.T) {
	ev := newTestEvaluator(t, nil)
	got, err := ev.Evaluate(context.Background(), Request{Operation: "scale_deployment", Namespace: "faults", Deployment: "x", Params: map[string]any{"replicas": 1}})
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if !got.Allow {
		t.Fatalf("faults should be allowed by default: %v", got.Reasons)
	}
	if ns := ev.AllowedNamespaces(); len(ns) != 1 || ns[0] != "faults" {
		t.Errorf("AllowedNamespaces() = %v, want [faults]", ns)
	}
}

func TestMalformedPolicyFailsClosedAtLoadTime(t *testing.T) {
	dir := t.TempDir()
	bad := filepath.Join(dir, "bad.rego")
	if err := os.WriteFile(bad, []byte("package edap.remediation\nthis is not rego"), 0o600); err != nil {
		t.Fatalf("write bad policy: %v", err)
	}
	if _, err := NewEvaluator(bad, []string{"faults"}, nil); err == nil {
		t.Fatal("NewEvaluator accepted malformed Rego; want error")
	}
}

func TestDecisionDeniesWhenPolicyFileMissing(t *testing.T) {
	if _, err := NewEvaluator(filepath.Join(t.TempDir(), "nope.rego"), nil, nil); err == nil {
		t.Fatal("NewEvaluator accepted a missing policy path; want error")
	}
}

func TestLimitsAreEnforcedFromInput(t *testing.T) {
	limits := DefaultLimits()
	limits.MaxReplicas = 1
	limits.MaxCPURequest = 2
	limits.MaxMemoryRequestByte = 1 << 30
	limits.MaxCPULimit = 2
	limits.MaxMemoryLimitByte = 1 << 30
	ev, err := NewEvaluatorWithConfig(Config{
		Path:              policyPath(t),
		AllowedNamespaces: []string{"faults"},
		Limits:            limits,
	})
	if err != nil {
		t.Fatalf("NewEvaluatorWithConfig: %v", err)
	}
	ctx := context.Background()

	got, err := ev.Evaluate(ctx, Request{Operation: "scale_deployment", Namespace: "faults", Deployment: "x", Params: map[string]any{"replicas": 2}})
	if err != nil {
		t.Fatalf("Evaluate scale: %v", err)
	}
	if got.Allow {
		t.Fatalf("replicas 2 should be denied when max_replicas=1: %v", got.Reasons)
	}
	got, err = ev.Evaluate(ctx, Request{Operation: "patch_resources", Namespace: "faults", Deployment: "x", Params: map[string]any{"cpu_request": "3"}})
	if err != nil {
		t.Fatalf("Evaluate patch: %v", err)
	}
	if got.Allow {
		t.Fatalf("cpu_request 3 should be denied when max_cpu_request=2: %v", got.Reasons)
	}
}
