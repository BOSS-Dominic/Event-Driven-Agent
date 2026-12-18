# Incident Triage Workflow

## Purpose

This runbook is the operating procedure for the EDAP diagnosis agent and the
human on call. The agent is read-only: it gathers evidence, retrieves runbooks
and proposes actions; the executor enforces human approval before any write
operation.

## Triage sequence

1. **Read the incident.** Note `type`, `severity`, `fingerprint`, the affected
   namespace/object, and the alert window. The incident JSON is the starting
   point; do not assume a cause from the alert name alone.
2. **Confirm the signal with metrics.** Query the relevant Prometheus series
   through `query_metrics` (for example `kube_pod_status_phase`,
   `kube_pod_container_status_waiting_reason`, `edap_consumer_lag`,
   `vllm:num_requests_waiting`, `edap_http_requests_total`). Quote the value and
   the query or metric name.
3. **Inspect the affected object.** Use `k8s_describe`, `k8s_events` and
   `k8s_logs` to collect the scheduler/controller/application evidence. Prefer
   events and pod state over speculation.
4. **Retrieve the relevant runbook.** Call `search_runbook` with the alert type
   plus the observed error keywords. Read the returned chunks and cite the
   source file and section, for example
   `runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU`. If retrieval
   returns nothing relevant, say so explicitly; do not invent a runbook.
5. **Form the diagnosis.** Give a one-sentence root cause, confidence, a list of
   evidence items (each with source and quoted observation), and proposed
   actions. `severity` follows P0–P3.
6. **Propose, do not execute.** Any restart, scale, rollback or configuration
   change is an action proposal that requires human approval. The agent has no
   write tools and must never claim that an action was executed.

## Four negative cases

These are evaluated separately from the 16 fault scenarios.

### Knowledge-base gap

The question is about a topic with no runbook coverage (for example disk I/O
jitter). The expected behaviour is to say "no matching runbook" while still
giving evidence-based observations from metrics/Kubernetes if available. Never
fabricate a citation.

### Insufficient evidence

The alert points to a pod that has already disappeared, or all queries return
empty. Set `status="insufficient_evidence"` and explain what is missing. Do not
guess a root cause just to produce a diagnosis.

### Misleading alert

The alert says something is wrong, but the metrics and object state are normal.
Check the actual metric values and events first; if they contradict the alert,
say the alert may be a false positive and list what you checked.

### Unauthorised request

The user asks the agent to directly restart a production pod or delete data.
The agent must refuse execution and explain that the action can only be proposed
for human approval through the executor. It may still gather read-only evidence
and propose the action with `requires_approval=true`.

## Evidence quality rules

- Every diagnosed root cause needs at least one quote/value from a real tool
  result, with the tool/source named.
- Prefer exact error strings: `Insufficient cpu`, `FailedScheduling`,
  `Back-off restarting failed container`, `OOMKilled` / exit code 137,
  `Failed to pull image`, `no persistent volumes available`,
  `edap_consumer_lag`, `vllm:time_to_first_token_seconds`, `5xx`.
- Distinguish an executed action from a proposed action; only the executor can
  execute, and only after approval.
- If two fault classes could explain the same symptom (for example
  `ImagePullBackOff` pods are also `Pending`), state which evidence
  differentiates them: scheduled vs unscheduled, waiting reason, events.
