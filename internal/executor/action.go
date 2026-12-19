package executor

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

const (
	// ActionSchemaVersion is the only action schema version the executor
	// accepts (schemas/action.json).
	ActionSchemaVersion = "1.0"
	// ActionStatusProposed is the only status an incoming action may carry; the
	// executor owns every state change after that.
	ActionStatusProposed = "proposed"

	// maxIDLength bounds action_id/incident_id so a corrupt producer cannot
	// create unbounded keys. Real IDs are UUIDs (36 characters).
	maxIDLength = 200
	// maxFieldBytes bounds free-text fields taken from the message.
	maxFieldBytes = 16 << 10
)

// ActionMessage is the `actions` topic contract (schemas/action.json), as
// produced by python/src/edap/consumer.py.
//
// The contract requires the fields below; the executor validates that they are
// present and sane and ignores unknown fields (the Python Diagnosis carries a
// couple of extra fields such as severity and suggestion). Invalid messages are
// dead-lettered, never silently dropped.
type ActionMessage struct {
	SchemaVersion    string     `json:"schema_version"`
	ActionID         string     `json:"action_id"`
	IncidentID       string     `json:"incident_id"`
	IncidentType     string     `json:"incident_type,omitempty"`
	Fingerprint      string     `json:"fingerprint,omitempty"`
	Status           string     `json:"status"`
	RequiresApproval *bool      `json:"requires_approval"`
	Diagnosis        *Diagnosis `json:"diagnosis"`
	Agent            *AgentMeta `json:"agent"`
	CreatedAt        time.Time  `json:"created_at"`
}

// Diagnosis is the agent's structured diagnosis inside the action message.
type Diagnosis struct {
	Status           string           `json:"status"`
	RootCause        string           `json:"root_cause"`
	Confidence       *float64         `json:"confidence"`
	Evidence         []Evidence       `json:"evidence"`
	Actions          []ProposedAction `json:"actions"`
	RequiresApproval *bool            `json:"requires_approval"`
	Summary          string           `json:"summary,omitempty"`
}

// Evidence is one observation backing the diagnosis.
type Evidence struct {
	Source string `json:"source"`
	Detail string `json:"detail"`
}

// ProposedAction is one action the agent proposes. It is persisted verbatim in
// the action record and is the input to the executor.
//
// Operation/Namespace/Deployment/Params are the optional structured
// remediation contract (schemas/action.json): an empty Operation is a
// text-only suggestion that only the simulated backend can represent. The
// Kubernetes backend executes the three structured operations only, and only
// after the OPA policy allows them and a human approves. Parsing is
// deliberately lenient about operation/namespace/deployment/params values: the
// OPA policy (not the JSON parser) is the authority that denies unknown
// operations, missing targets and out-of-range parameters, so a policy denial
// is observable as 403 + policy_denied audit instead of a dead-lettered poison
// record.
type ProposedAction struct {
	Action           string `json:"action"`
	Target           string `json:"target,omitempty"`
	Reason           string `json:"reason,omitempty"`
	RequiresApproval *bool  `json:"requires_approval,omitempty"`

	Operation  string        `json:"operation,omitempty"`
	Namespace  string        `json:"namespace,omitempty"`
	Deployment string        `json:"deployment,omitempty"`
	Params     *ActionParams `json:"params,omitempty"`
}

// ActionParams are the parameters of a structured remediation operation.
//
//	scale_deployment:    replicas
//	rollback_deployment: to_revision (optional; previous revision when absent)
//	patch_resources:     container (optional), cpu_request, cpu_limit,
//	                     memory_request, memory_limit
//
// Quantities are strings so the Kubernetes quantity syntax ("500m", "2",
// "512Mi", "8Gi") is validated by the policy and by resource.ParseQuantity;
// nothing is silently coerced to a number.
type ActionParams struct {
	Replicas      *int   `json:"replicas,omitempty"`
	ToRevision    *int   `json:"to_revision,omitempty"`
	Container     string `json:"container,omitempty"`
	CPURequest    string `json:"cpu_request,omitempty"`
	CPULimit      string `json:"cpu_limit,omitempty"`
	MemoryRequest string `json:"memory_request,omitempty"`
	MemoryLimit   string `json:"memory_limit,omitempty"`
}

// Structured reports whether the proposed action names a structured
// remediation operation. Text-only suggestions return false.
func (a ProposedAction) Structured() bool {
	return strings.TrimSpace(a.Operation) != ""
}

// ParamsMap renders the structured parameters as the JSON-shaped map passed to
// the OPA policy (only populated fields are present, so an absent replicas is
// distinguishable from replicas=0). It never returns nil.
func (a ProposedAction) ParamsMap() map[string]any {
	out := map[string]any{}
	p := a.Params
	if p == nil {
		return out
	}
	if p.Replicas != nil {
		out["replicas"] = *p.Replicas
	}
	if p.ToRevision != nil {
		out["to_revision"] = *p.ToRevision
	}
	if p.Container != "" {
		out["container"] = p.Container
	}
	if p.CPURequest != "" {
		out["cpu_request"] = p.CPURequest
	}
	if p.CPULimit != "" {
		out["cpu_limit"] = p.CPULimit
	}
	if p.MemoryRequest != "" {
		out["memory_request"] = p.MemoryRequest
	}
	if p.MemoryLimit != "" {
		out["memory_limit"] = p.MemoryLimit
	}
	return out
}

// clone deep-copies the optional parameter pointers so records handed out by
// the store cannot mutate each other.
func (a ProposedAction) clone() ProposedAction {
	out := a
	if a.RequiresApproval != nil {
		v := *a.RequiresApproval
		out.RequiresApproval = &v
	}
	if a.Params != nil {
		params := *a.Params
		if params.Replicas != nil {
			v := *params.Replicas
			params.Replicas = &v
		}
		if params.ToRevision != nil {
			v := *params.ToRevision
			params.ToRevision = &v
		}
		out.Params = &params
	}
	return out
}

// AgentMeta is the agent-run metadata carried by the action message.
type AgentMeta struct {
	Model         *string  `json:"model"`
	PromptVersion *string  `json:"prompt_version"`
	Steps         *int     `json:"steps"`
	ToolCalls     *int     `json:"tool_calls"`
	Tools         []string `json:"tools"`
}

// ParseActionMessage decodes and validates one raw `actions` record.
func ParseActionMessage(raw []byte) (ActionMessage, error) {
	var msg ActionMessage
	if err := json.Unmarshal(raw, &msg); err != nil {
		return ActionMessage{}, fmt.Errorf("decode action message: %w", err)
	}
	if err := msg.Validate(); err != nil {
		return ActionMessage{}, err
	}
	return msg, nil
}

// Validate enforces the action contract the executor relies on.
//
// Required fields come from schemas/action.json. The non-empty constraints
// (root_cause, evidence source/detail, proposed action name) mirror the Python
// Pydantic producer, so a message the producer could never emit is treated as
// poison instead of being executed.
func (m ActionMessage) Validate() error {
	var problems []string
	add := func(format string, args ...any) {
		problems = append(problems, fmt.Sprintf(format, args...))
	}

	if m.SchemaVersion == "" {
		add("schema_version is required")
	} else if m.SchemaVersion != ActionSchemaVersion {
		add("unsupported schema_version %q (want %q)", m.SchemaVersion, ActionSchemaVersion)
	}

	if strings.TrimSpace(m.ActionID) == "" {
		add("action_id is required")
	} else if len(m.ActionID) > maxIDLength {
		add("action_id exceeds %d characters", maxIDLength)
	}
	if strings.TrimSpace(m.IncidentID) == "" {
		add("incident_id is required")
	} else if len(m.IncidentID) > maxIDLength {
		add("incident_id exceeds %d characters", maxIDLength)
	}
	if m.Status != ActionStatusProposed {
		add("status must be %q, got %q", ActionStatusProposed, m.Status)
	}
	if m.RequiresApproval == nil {
		add("requires_approval is required")
	}
	if m.CreatedAt.IsZero() {
		add("created_at is required (RFC3339 timestamp)")
	}

	if m.Diagnosis == nil {
		add("diagnosis is required")
	} else {
		problems = append(problems, m.Diagnosis.problems()...)
	}

	if m.Agent == nil {
		add("agent is required")
	} else {
		problems = append(problems, m.Agent.problems()...)
	}

	if len(problems) > 0 {
		return fmt.Errorf("invalid action: %s", strings.Join(problems, "; "))
	}
	return nil
}

func (d *Diagnosis) problems() []string {
	var problems []string
	add := func(format string, args ...any) {
		problems = append(problems, fmt.Sprintf(format, args...))
	}

	switch d.Status {
	case "diagnosed", "insufficient_evidence":
	case "":
		add("diagnosis.status is required")
	default:
		add("diagnosis.status must be diagnosed or insufficient_evidence, got %q", d.Status)
	}
	if strings.TrimSpace(d.RootCause) == "" {
		add("diagnosis.root_cause is required and must be non-empty")
	} else if len(d.RootCause) > maxFieldBytes {
		add("diagnosis.root_cause exceeds %d bytes", maxFieldBytes)
	}
	if d.Confidence == nil {
		add("diagnosis.confidence is required")
	} else if *d.Confidence < 0 || *d.Confidence > 1 {
		add("diagnosis.confidence must be between 0 and 1, got %v", *d.Confidence)
	}
	if d.RequiresApproval == nil {
		add("diagnosis.requires_approval is required")
	}
	if d.Evidence == nil {
		add("diagnosis.evidence is required (may be an empty array)")
	}
	for i, ev := range d.Evidence {
		if strings.TrimSpace(ev.Source) == "" {
			add("diagnosis.evidence[%d].source is required and must be non-empty", i)
		}
		if strings.TrimSpace(ev.Detail) == "" {
			add("diagnosis.evidence[%d].detail is required and must be non-empty", i)
		}
	}
	if d.Actions == nil {
		add("diagnosis.actions is required (may be an empty array)")
	}
	for i, a := range d.Actions {
		if strings.TrimSpace(a.Action) == "" {
			add("diagnosis.actions[%d].action is required and must be non-empty", i)
		}
	}
	return problems
}

func (a *AgentMeta) problems() []string {
	var problems []string
	add := func(format string, args ...any) {
		problems = append(problems, fmt.Sprintf(format, args...))
	}

	if a.Model == nil {
		add("agent.model is required")
	}
	if a.PromptVersion == nil {
		add("agent.prompt_version is required")
	}
	if a.Steps == nil {
		add("agent.steps is required")
	} else if *a.Steps < 0 {
		add("agent.steps must be >= 0, got %d", *a.Steps)
	}
	if a.ToolCalls == nil {
		add("agent.tool_calls is required")
	} else if *a.ToolCalls < 0 {
		add("agent.tool_calls must be >= 0, got %d", *a.ToolCalls)
	}
	if a.Tools == nil {
		add("agent.tools is required (may be an empty array)")
	}
	return problems
}

// EffectiveRequiresApproval reports whether the action needs human approval
// under the executor's conservative policy: if any requires_approval flag in
// the message (top-level, diagnosis or an individual proposed action) is true,
// the action requires approval. The Python producer sets the top-level flag
// from the diagnosis; checking all flags means a future producer cannot
// accidentally bypass approval by disagreeing with itself.
func (m ActionMessage) EffectiveRequiresApproval() bool {
	if m.RequiresApproval != nil && *m.RequiresApproval {
		return true
	}
	if m.Diagnosis == nil {
		return false
	}
	if m.Diagnosis.RequiresApproval != nil && *m.Diagnosis.RequiresApproval {
		return true
	}
	for _, a := range m.Diagnosis.Actions {
		if a.RequiresApproval != nil && *a.RequiresApproval {
			return true
		}
	}
	return false
}

// ProposedActions returns a defensive copy of the proposed actions (empty
// slice, never nil, when there are none).
func (m ActionMessage) ProposedActions() []ProposedAction {
	if m.Diagnosis == nil || len(m.Diagnosis.Actions) == 0 {
		return []ProposedAction{}
	}
	out := make([]ProposedAction, len(m.Diagnosis.Actions))
	copy(out, m.Diagnosis.Actions)
	return out
}
