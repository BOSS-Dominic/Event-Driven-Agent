package main

import (
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/executor"
)

func discardTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func writeFile(path, content string) error {
	return os.WriteFile(path, []byte(content), 0o600)
}

// policyForTest is the canonical Rego policy relative to cmd/executor.
func policyForTest(t *testing.T) string {
	t.Helper()
	p := filepath.Join("..", "..", "deploy", "policies", "remediation.rego")
	return p
}

func TestBuildExecutorSimulatedIsDefault(t *testing.T) {
	exec, gate, err := buildExecutor(executor.ExecutionModeSimulated, "does/not/exist.rego", []string{"faults"}, time.Second, time.Second, discardTestLogger())
	if err != nil {
		t.Fatalf("buildExecutor(simulated): %v", err)
	}
	if gate != nil {
		t.Error("simulated backend loaded a policy gate; it must not need the Rego policy")
	}
	if exec == nil {
		t.Fatal("executor = nil")
	}
	reporter, ok := exec.(executor.ExecutionModeReporter)
	if !ok {
		t.Fatalf("executor %T does not report its execution mode", exec)
	}
	if reporter.ExecutionMode() != executor.ExecutionModeSimulated {
		t.Errorf("mode = %q, want simulated", reporter.ExecutionMode())
	}
}

func TestBuildExecutorRejectsInvalidBackend(t *testing.T) {
	for _, backend := range []string{"", "k8s", "real", "kubernetes ", "Simulated"} {
		_, _, err := buildExecutor(backend, policyForTest(t), []string{"faults"}, time.Second, time.Second, discardTestLogger())
		if err == nil {
			t.Errorf("buildExecutor(%q) = nil error, want invalid backend error", backend)
		} else if !strings.Contains(err.Error(), "invalid EXECUTOR_BACKEND") {
			t.Errorf("buildExecutor(%q) error = %v, want invalid EXECUTOR_BACKEND", backend, err)
		}
	}
}

func TestBuildExecutorKubernetesRequiresNamespaces(t *testing.T) {
	_, _, err := buildExecutor(executor.ExecutionModeKubernetes, policyForTest(t), nil, time.Second, time.Second, discardTestLogger())
	if err == nil || !strings.Contains(err.Error(), "EXECUTOR_ALLOWED_NAMESPACES") {
		t.Fatalf("error = %v, want EXECUTOR_ALLOWED_NAMESPACES error", err)
	}
}

func TestBuildExecutorKubernetesRequiresValidPolicy(t *testing.T) {
	// A missing policy path fails before any Kubernetes client is built.
	_, _, err := buildExecutor(executor.ExecutionModeKubernetes, filepath.Join(t.TempDir(), "missing.rego"), []string{"faults"}, time.Second, time.Second, discardTestLogger())
	if err == nil || !strings.Contains(err.Error(), "EXECUTOR_POLICY_PATH") {
		t.Fatalf("error = %v, want policy load error", err)
	}

	// A malformed policy also fails startup.
	bad := filepath.Join(t.TempDir(), "bad.rego")
	if err := writeFile(bad, "package edap.remediation\nnot valid rego at all"); err != nil {
		t.Fatalf("write bad policy: %v", err)
	}
	if _, _, err := buildExecutor(executor.ExecutionModeKubernetes, bad, []string{"faults"}, time.Second, time.Second, discardTestLogger()); err == nil {
		t.Fatal("buildExecutor accepted malformed Rego; want startup error")
	}
}

func TestBuildExecutorKubernetesValidPolicyInvalidKubeconfigFails(t *testing.T) {
	// With a valid policy but an unusable kubeconfig, startup fails cleanly
	// (no clientset, no silent fallback to simulated).
	t.Setenv("KUBECONFIG", filepath.Join(t.TempDir(), "no-such-kubeconfig"))
	_, _, err := buildExecutor(executor.ExecutionModeKubernetes, policyForTest(t), []string{"faults"}, time.Second, time.Second, discardTestLogger())
	if err == nil {
		t.Fatal("buildExecutor succeeded with an invalid KUBECONFIG; want error")
	}
	if !strings.Contains(err.Error(), "Kubernetes client config") {
		t.Errorf("error = %v, want Kubernetes client config failure", err)
	}
}
