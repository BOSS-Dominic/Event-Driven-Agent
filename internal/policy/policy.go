// Package policy evaluates the remediation authorization policy with the real
// Open Policy Agent (OPA) Rego evaluator.
//
// The policy source lives in deploy/policies/remediation.rego (package
// edap.remediation). Nothing in this package re-implements the rules in Go:
// every allow/deny decision is produced by OPA from that Rego file. Go only
// builds the input document, hands the fixed safety caps and the configured
// allowed namespaces to OPA, and fails closed if OPA cannot produce a decision.
package policy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/open-policy-agent/opa/v1/rego"
)

// PolicyName is the Rego package the executor loads.
const PolicyName = "edap.remediation"

// DefaultPolicyPath is the repository-relative location of the policy. It is
// overridable with EXECUTOR_POLICY_PATH.
const DefaultPolicyPath = "deploy/policies/remediation.rego"

// DefaultAllowedNamespaces is the only namespace the policy allows out of the
// box. Override with EXECUTOR_ALLOWED_NAMESPACES (comma-separated).
var DefaultAllowedNamespaces = []string{"faults"}

// DefaultAllowedOperations mirrors the operations the Kubernetes backend
// implements. It is passed to OPA as input.allowed_operations.
var DefaultAllowedOperations = []string{"scale_deployment", "rollback_deployment", "patch_resources"}

// Limits are the fixed safety caps enforced by the policy. They are passed to
// the Rego policy as input.limits; the Rego file carries the same defaults for
// standalone `opa eval` use.
type Limits struct {
	MaxReplicas          int   `json:"max_replicas"`
	MaxCPURequest        int   `json:"max_cpu_request"`
	MaxMemoryRequestByte int64 `json:"max_memory_request_bytes"`
	MaxCPULimit          int   `json:"max_cpu_limit"`
	MaxMemoryLimitByte   int64 `json:"max_memory_limit_bytes"`
}

// DefaultLimits returns the documented caps: replicas 0..3, CPU <= 8 cores,
// memory <= 8Gi (8 * 1024^3 bytes).
func DefaultLimits() Limits {
	const eightGiB = int64(8) << 30
	return Limits{
		MaxReplicas:          3,
		MaxCPURequest:        8,
		MaxMemoryRequestByte: eightGiB,
		MaxCPULimit:          8,
		MaxMemoryLimitByte:   eightGiB,
	}
}

// Request is one proposed structured operation to authorize.
type Request struct {
	ActionID   string         `json:"action_id,omitempty"`
	IncidentID string         `json:"incident_id,omitempty"`
	Operation  string         `json:"operation"`
	Namespace  string         `json:"namespace"`
	Deployment string         `json:"deployment"`
	Params     map[string]any `json:"params"`
}

// Decision is the policy result for one operation. Allow is true only when
// the Rego policy reported zero violations; Reasons explains a denial.
type Decision struct {
	Allow      bool     `json:"allow"`
	Reasons    []string `json:"reasons"`
	Operation  string   `json:"operation"`
	Namespace  string   `json:"namespace"`
	Deployment string   `json:"deployment"`
	Policy     string   `json:"policy"`
}

// Config controls the evaluator.
type Config struct {
	// Path is the Rego policy file to load. Required.
	Path string
	// AllowedNamespaces are the only namespaces the policy may touch. Empty
	// means DefaultAllowedNamespaces.
	AllowedNamespaces []string
	// AllowedOperations defaults to DefaultAllowedOperations.
	AllowedOperations []string
	// Limits defaults to DefaultLimits.
	Limits Limits
	Logger *slog.Logger
}

// Evaluator is a prepared OPA Rego query. It is safe for concurrent use.
type Evaluator struct {
	query             rego.PreparedEvalQuery
	path              string
	allowedNamespaces []string
	allowedOperations []string
	limits            Limits
}

// NewEvaluator loads and prepares the Rego policy at path with the default
// allowed namespaces (faults) and limits.
func NewEvaluator(path string, allowedNamespaces []string, logger *slog.Logger) (*Evaluator, error) {
	return NewEvaluatorWithConfig(Config{
		Path:              path,
		AllowedNamespaces: allowedNamespaces,
		Logger:            logger,
	})
}

// NewEvaluatorWithConfig loads and prepares the Rego policy. The file is parsed
// and compiled by OPA at construction time, so a malformed policy fails
// executor startup rather than an individual approval.
func NewEvaluatorWithConfig(cfg Config) (*Evaluator, error) {
	path := strings.TrimSpace(cfg.Path)
	if path == "" {
		return nil, errors.New("policy path is empty")
	}
	if _, err := os.Stat(path); err != nil {
		return nil, fmt.Errorf("policy file %q: %w", path, err)
	}

	ns := normalizeList(cfg.AllowedNamespaces)
	if len(ns) == 0 {
		ns = append([]string(nil), DefaultAllowedNamespaces...)
	}
	ops := normalizeList(cfg.AllowedOperations)
	if len(ops) == 0 {
		ops = append([]string(nil), DefaultAllowedOperations...)
	}
	limits := cfg.Limits
	if limits == (Limits{}) {
		limits = DefaultLimits()
	}
	if limits.MaxReplicas < 0 || limits.MaxCPURequest <= 0 || limits.MaxCPULimit <= 0 ||
		limits.MaxMemoryRequestByte <= 0 || limits.MaxMemoryLimitByte <= 0 {
		return nil, fmt.Errorf("invalid policy limits %+v", limits)
	}

	// The package name is part of the query; load exactly one policy file so a
	// caller cannot accidentally merge an unrelated package with the same name.
	query := "data." + PolicyName + ".decision"
	r := rego.New(
		rego.Query(query),
		rego.Load([]string{path}, nil),
		rego.StrictBuiltinErrors(false),
	)
	prepared, err := r.PrepareForEval(context.Background())
	if err != nil {
		return nil, fmt.Errorf("prepare Rego policy %q: %w", path, err)
	}

	if cfg.Logger != nil {
		cfg.Logger.Info("remediation policy loaded",
			"policy", PolicyName, "path", path,
			"allowed_namespaces", ns, "allowed_operations", ops,
			"max_replicas", limits.MaxReplicas,
			"max_cpu_request", limits.MaxCPURequest,
			"max_memory_request_bytes", limits.MaxMemoryRequestByte)
	}
	return &Evaluator{
		query:             prepared,
		path:              path,
		allowedNamespaces: ns,
		allowedOperations: ops,
		limits:            limits,
	}, nil
}

// Path returns the policy file this evaluator was built from.
func (e *Evaluator) Path() string { return e.path }

// AllowedNamespaces returns the configured namespace allow-list.
func (e *Evaluator) AllowedNamespaces() []string {
	return append([]string(nil), e.allowedNamespaces...)
}

// Input builds the OPA input document for one request.
func (e *Evaluator) Input(req Request) map[string]any {
	params := req.Params
	if params == nil {
		params = map[string]any{}
	}
	return map[string]any{
		"action_id":          req.ActionID,
		"incident_id":        req.IncidentID,
		"operation":          req.Operation,
		"namespace":          req.Namespace,
		"deployment":         req.Deployment,
		"params":             params,
		"allowed_namespaces": append([]string(nil), e.allowedNamespaces...),
		"allowed_operations": append([]string(nil), e.allowedOperations...),
		"limits":             e.limits,
	}
}

// Evaluate runs the prepared Rego query for req. It returns a Decision with
// Allow=false when the policy reports any violation. An error means OPA could
// not evaluate the policy at all: callers must treat that as a denial (fail
// closed) and must not perform the Kubernetes write.
func (e *Evaluator) Evaluate(ctx context.Context, req Request) (Decision, error) {
	if err := ctx.Err(); err != nil {
		return Decision{}, err
	}

	rs, err := e.query.Eval(ctx, rego.EvalInput(e.Input(req)))
	if err != nil {
		return Decision{}, fmt.Errorf("evaluate Rego policy %q: %w", e.path, err)
	}
	if len(rs) == 0 || len(rs[0].Expressions) == 0 {
		return Decision{}, fmt.Errorf("evaluate Rego policy %q: no decision produced", e.path)
	}

	var decision Decision
	encoded, err := json.Marshal(rs[0].Expressions[0].Value)
	if err != nil {
		return Decision{}, fmt.Errorf("encode policy decision: %w", err)
	}
	if err := json.Unmarshal(encoded, &decision); err != nil {
		return Decision{}, fmt.Errorf("decode policy decision: %w", err)
	}

	// Fail closed: anything the policy did not explicitly allow is denied, and
	// a decision that claims allow=true while listing reasons is treated as a
	// denial so a broken policy can never authorize a write.
	if decision.Policy == "" {
		decision.Policy = PolicyName
	}
	if decision.Allow && len(decision.Reasons) > 0 {
		decision.Allow = false
		decision.Reasons = append([]string{"policy reported reasons alongside allow=true; failing closed"}, decision.Reasons...)
	}
	if !decision.Allow && len(decision.Reasons) == 0 {
		decision.Reasons = []string{"denied by policy with no reason (failing closed)"}
	}
	if decision.Reasons == nil {
		decision.Reasons = []string{}
	}
	return decision, nil
}

func normalizeList(values []string) []string {
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, raw := range values {
		v := strings.TrimSpace(raw)
		if v == "" {
			continue
		}
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out
}
