package executor

import (
	"strings"
	"testing"
)

func TestParseActionMessageAcceptsPodPendingFixture(t *testing.T) {
	msg := fixtureMessage(t, "action_pod_pending.json")

	if msg.ActionID != "937a9058-e076-588e-8e65-27d72ef3dc7e" {
		t.Errorf("action_id = %q", msg.ActionID)
	}
	if msg.IncidentID != "02fd8bcd-6505-5a6a-a214-ddefff2c196a" {
		t.Errorf("incident_id = %q", msg.IncidentID)
	}
	if msg.SchemaVersion != "1.0" || msg.Status != "proposed" {
		t.Errorf("schema_version/status = %q/%q", msg.SchemaVersion, msg.Status)
	}
	if !msg.EffectiveRequiresApproval() {
		t.Error("EffectiveRequiresApproval() = false, want true")
	}
	if msg.Diagnosis == nil || len(msg.Diagnosis.Actions) != 2 {
		t.Fatalf("diagnosis.actions = %+v, want 2 actions", msg.Diagnosis)
	}
	if msg.Agent == nil || msg.Agent.PromptVersion == nil || *msg.Agent.PromptVersion != "2026-12-18.2" {
		t.Errorf("agent.prompt_version not preserved: %+v", msg.Agent)
	}
	if got := msg.ProposedActions(); len(got) != 2 || got[0].Action != "update nodeSelector" {
		t.Errorf("ProposedActions() = %+v", got)
	}
}

// TestParseActionMessageAcceptsLivePVCPSFixture runs the contract check against
// the exact JSON produced by the live Python consumer (DeepSeek + RAG,
// incident 60c508bc-... pvc_pending, 2026-12-18). It carries extra diagnosis
// fields (severity, suggestion) that are not in schemas/action.json; the
// executor must accept them because the Python Diagnosis model emits them.
func TestParseActionMessageAcceptsLivePVCPSFixture(t *testing.T) {
	raw := readFixture(t, "action_live_pvc_pending.json")
	msg, err := ParseActionMessage(raw)
	if err != nil {
		t.Fatalf("live action message rejected: %v", err)
	}
	if msg.ActionID != "5a372e58-cacc-516a-8aa6-f5a2e6c708cb" {
		t.Errorf("action_id = %q", msg.ActionID)
	}
	if msg.IncidentID != "60c508bc-2810-5c40-80b4-59b2ff413352" {
		t.Errorf("incident_id = %q", msg.IncidentID)
	}
	if msg.IncidentType != "pvc_pending" {
		t.Errorf("incident_type = %q", msg.IncidentType)
	}
	if !msg.EffectiveRequiresApproval() {
		t.Error("EffectiveRequiresApproval() = false, want true")
	}
	if len(msg.Diagnosis.Evidence) != 7 {
		t.Errorf("evidence count = %d, want 7", len(msg.Diagnosis.Evidence))
	}
	if len(msg.Diagnosis.Actions) != 2 {
		t.Errorf("actions count = %d, want 2", len(msg.Diagnosis.Actions))
	}
	if msg.Agent == nil || msg.Agent.Model == nil || *msg.Agent.Model != "deepseek-chat" {
		t.Errorf("agent.model not preserved: %+v", msg.Agent)
	}
	if msg.Agent.PromptVersion == nil || *msg.Agent.PromptVersion != "2026-12-18.2" {
		t.Errorf("agent.prompt_version not preserved: %+v", msg.Agent)
	}
	if got := msg.ProposedActions(); len(got) != 2 || got[0].RequiresApproval == nil || !*got[0].RequiresApproval {
		t.Errorf("ProposedActions() = %+v", got)
	}
}

func TestParseActionMessageRejectsInvalidContracts(t *testing.T) {
	cases := []struct {
		name    string
		raw     []byte
		wantErr string
	}{
		{
			name:    "not JSON",
			raw:     []byte(`{"action_id":`),
			wantErr: "decode action message",
		},
		{
			name:    "JSON null",
			raw:     []byte(`null`),
			wantErr: "schema_version is required",
		},
		{
			name:    "JSON array",
			raw:     []byte(`[]`),
			wantErr: "decode action message",
		},
		{
			name:    "missing schema_version",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { delete(m, "schema_version") }),
			wantErr: "schema_version is required",
		},
		{
			name:    "unsupported schema_version",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { m["schema_version"] = "2.0" }),
			wantErr: `unsupported schema_version "2.0"`,
		},
		{
			name:    "missing action_id",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { delete(m, "action_id") }),
			wantErr: "action_id is required",
		},
		{
			name:    "whitespace action_id",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { m["action_id"] = "   " }),
			wantErr: "action_id is required",
		},
		{
			name:    "action_id too long",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { m["action_id"] = strings.Repeat("a", 201) }),
			wantErr: "action_id exceeds",
		},
		{
			name:    "missing incident_id",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { delete(m, "incident_id") }),
			wantErr: "incident_id is required",
		},
		{
			name:    "status not proposed",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { m["status"] = "executed" }),
			wantErr: `status must be "proposed"`,
		},
		{
			name:    "missing top-level requires_approval",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { delete(m, "requires_approval") }),
			wantErr: "requires_approval is required",
		},
		{
			name:    "missing created_at",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { delete(m, "created_at") }),
			wantErr: "created_at is required",
		},
		{
			name:    "malformed created_at",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { m["created_at"] = "yesterday" }),
			wantErr: "decode action message",
		},
		{
			name:    "missing diagnosis",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { delete(m, "diagnosis") }),
			wantErr: "diagnosis is required",
		},
		{
			name:    "invalid diagnosis status",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { diagnosisOf(m)["status"] = "maybe" }),
			wantErr: "diagnosis.status must be diagnosed or insufficient_evidence",
		},
		{
			name:    "empty root_cause",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { diagnosisOf(m)["root_cause"] = "  " }),
			wantErr: "diagnosis.root_cause is required",
		},
		{
			name:    "missing confidence",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { delete(diagnosisOf(m), "confidence") }),
			wantErr: "diagnosis.confidence is required",
		},
		{
			name:    "confidence out of range",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { diagnosisOf(m)["confidence"] = 1.2 }),
			wantErr: "diagnosis.confidence must be between 0 and 1",
		},
		{
			name:    "missing diagnosis.requires_approval",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { delete(diagnosisOf(m), "requires_approval") }),
			wantErr: "diagnosis.requires_approval is required",
		},
		{
			name:    "missing evidence array",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { delete(diagnosisOf(m), "evidence") }),
			wantErr: "diagnosis.evidence is required",
		},
		{
			name: "empty evidence source",
			raw: mutateFixture(t, "action_pod_pending.json", func(m map[string]any) {
				diagnosisOf(m)["evidence"].([]any)[0].(map[string]any)["source"] = ""
			}),
			wantErr: "diagnosis.evidence[0].source",
		},
		{
			name: "missing evidence detail",
			raw: mutateFixture(t, "action_pod_pending.json", func(m map[string]any) {
				delete(diagnosisOf(m)["evidence"].([]any)[0].(map[string]any), "detail")
			}),
			wantErr: "diagnosis.evidence[0].detail",
		},
		{
			name:    "missing actions array",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { delete(diagnosisOf(m), "actions") }),
			wantErr: "diagnosis.actions is required",
		},
		{
			name: "empty proposed action name",
			raw: mutateFixture(t, "action_pod_pending.json", func(m map[string]any) {
				diagnosisOf(m)["actions"].([]any)[1].(map[string]any)["action"] = ""
			}),
			wantErr: "diagnosis.actions[1].action",
		},
		{
			name:    "missing agent",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { delete(m, "agent") }),
			wantErr: "agent is required",
		},
		{
			name:    "missing agent.model",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { delete(agentOf(m), "model") }),
			wantErr: "agent.model is required",
		},
		{
			name:    "missing agent.prompt_version",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { delete(agentOf(m), "prompt_version") }),
			wantErr: "agent.prompt_version is required",
		},
		{
			name:    "missing agent.steps",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { delete(agentOf(m), "steps") }),
			wantErr: "agent.steps is required",
		},
		{
			name:    "negative agent.steps",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { agentOf(m)["steps"] = -1 }),
			wantErr: "agent.steps must be >= 0",
		},
		{
			name:    "missing agent.tool_calls",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { delete(agentOf(m), "tool_calls") }),
			wantErr: "agent.tool_calls is required",
		},
		{
			name:    "missing agent.tools",
			raw:     mutateFixture(t, "action_pod_pending.json", func(m map[string]any) { delete(agentOf(m), "tools") }),
			wantErr: "agent.tools is required",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseActionMessage(tc.raw)
			if err == nil {
				t.Fatalf("ParseActionMessage() succeeded, want error containing %q", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestParseActionMessageAcceptsEmptyEvidenceAndActions(t *testing.T) {
	raw := mutateFixture(t, "action_no_approval.json", func(m map[string]any) {
		d := diagnosisOf(m)
		d["evidence"] = []any{}
		d["actions"] = []any{}
	})
	msg, err := ParseActionMessage(raw)
	if err != nil {
		t.Fatalf("ParseActionMessage() = %v, want valid message with empty arrays", err)
	}
	if len(msg.ProposedActions()) != 0 || msg.ProposedActions() == nil {
		t.Errorf("ProposedActions() = %#v, want non-nil empty slice", msg.ProposedActions())
	}
}

func TestEffectiveRequiresApproval(t *testing.T) {
	diag := func(top, diag bool, actionFlags ...*bool) ActionMessage {
		actions := make([]ProposedAction, 0, len(actionFlags))
		for _, flag := range actionFlags {
			actions = append(actions, ProposedAction{Action: "do", RequiresApproval: flag})
		}
		return ActionMessage{
			RequiresApproval: boolPtr(top),
			Diagnosis: &Diagnosis{
				RequiresApproval: boolPtr(diag),
				Actions:          actions,
			},
		}
	}

	cases := []struct {
		name string
		msg  ActionMessage
		want bool
	}{
		{"all false", diag(false, false, boolPtr(false), boolPtr(false)), false},
		{"all nil flags", diag(false, false), false},
		{"top-level true only", diag(true, false, boolPtr(false)), true},
		{"diagnosis true only", diag(false, true, boolPtr(false)), true},
		{"single action true", diag(false, false, boolPtr(false), boolPtr(true)), true},
		{"top-level false but diagnosis true", diag(false, true), true},
		{"top-level nil diagnosis true", ActionMessage{Diagnosis: &Diagnosis{RequiresApproval: boolPtr(true)}}, true},
		{"no diagnosis", ActionMessage{RequiresApproval: boolPtr(true)}, true},
		{"no diagnosis, false", ActionMessage{RequiresApproval: boolPtr(false)}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.msg.EffectiveRequiresApproval(); got != tc.want {
				t.Errorf("EffectiveRequiresApproval() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestCanTransition(t *testing.T) {
	allowed := []struct{ from, to State }{
		{StateProposed, StatePendingApproval},
		{StateProposed, StateApproved},
		{StatePendingApproval, StateApproved},
		{StatePendingApproval, StateRejected},
		{StateApproved, StateExecuted},
		{StateApproved, StateFailed},
	}
	for _, tc := range allowed {
		if !CanTransition(tc.from, tc.to) {
			t.Errorf("CanTransition(%s, %s) = false, want true", tc.from, tc.to)
		}
	}

	disallowed := []struct{ from, to State }{
		{StateProposed, StateExecuted},
		{StateProposed, StateRejected},
		{StatePendingApproval, StateExecuted},
		{StatePendingApproval, StateFailed},
		{StateApproved, StatePendingApproval},
		{StateApproved, StateRejected},
		{StateExecuted, StateApproved},
		{StateExecuted, StateFailed},
		{StateRejected, StateApproved},
		{StateFailed, StateExecuted},
		{StateFailed, StateApproved},
		{"", StateProposed},
		{StateExecuted, ""},
	}
	for _, tc := range disallowed {
		if CanTransition(tc.from, tc.to) {
			t.Errorf("CanTransition(%s, %s) = true, want false", tc.from, tc.to)
		}
	}
}

func TestTerminalStates(t *testing.T) {
	for _, st := range States {
		want := st == StateRejected || st == StateExecuted || st == StateFailed
		if got := st.Terminal(); got != want {
			t.Errorf("%s.Terminal() = %v, want %v", st, got, want)
		}
	}
}

func TestStatesValid(t *testing.T) {
	for _, st := range States {
		if !st.Valid() {
			t.Errorf("%s.Valid() = false", st)
		}
	}
	if State("bogus").Valid() {
		t.Error(`State("bogus").Valid() = true`)
	}
}
