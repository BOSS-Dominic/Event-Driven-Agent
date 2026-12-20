# Incident case memory and executor feedback

Status: **implemented and live-verified for retrieval, feedback persistence, real-agent
pending-cpu remediation, and a small live A/B** (2026-12-19, prompt `2026-12-19.2`).
The full live storm evaluation was completed on 2026-12-20: 6 alerts → 3 correlated
incidents, storm A 3→1, precision/recall 1.0, correlated agent root cause correct —
see `docs/correlation.md` and `eval/results/storm-20261220T085316Z.{json,md}`.

## What this adds

1. **Persistent cases** in `.edap/memory/cases.jsonl` (JSONL, no new dependency) plus an
   append-only `.edap/memory/feedback.jsonl` audit trail. A case records:
   - incident summary/fingerprint/type/workload/alertnames/labels (and correlation
     metadata for a correlated storm incident);
   - diagnosis: root cause, summary, suggestion, evidence (bounded), runbook citations,
     proposed actions (including the structured remediation fields);
   - outcome/feedback: `proposed → approved → executed → verified` (or
     `rejected`/`failed`/`verification_failed`), verification detail, execution mode,
     actor, note, timestamps;
   - provenance: `live`, `e2_seed`, `executor_feedback`, `api`.
2. **Deterministic retrieval** (`CaseMemory.search`): TF-IDF cosine over incident text
   plus exact structural boosts, returning top-k (default 3) with explainable component
   scores and a minimum score (default 0.18). No vector store/embedding dependency: the
   corpus is tens–hundreds of cases, and the deterministic scorer is auditable; the
   `search()` interface is the seam for an embedding index if the corpus grows.
3. **Bounded prompt injection** (`DiagnosisAgent._memory_block`): the top matches are
   rendered as a clearly labelled `SIMILAR PAST CASES (historical reference only - NOT
   live evidence and NOT runbook citations; verify everything with the current tools):`
   section (default max 2400 chars, header + per-case root cause, prior structured
   action, outcome/feedback, citations) appended to the initial human prompt. The system
   and finalize prompts both instruct the model that this section is reference only and
   must never be cited as evidence. Memory errors are logged and never fail a diagnosis.
4. **Feedback paths**:
   - `POST /feedback` on the agent API (`edap/api.py`) matches a case by `case_id`,
     `action_id` or `incident_id`, merges approved/rejected/executed/verified/
     verification_failed + verification/execution_mode/actor/note, appends the
     `feedback.jsonl` audit line, and returns the updated outcome (404 for unknown cases).
     `GET /memory/stats` and `GET /memory/cases` expose the store; `/healthz` reports
     `memory_enabled`, `memory_dir`, `memory_cases`; `POST /diagnose` includes a
     `memory` object (retrieved cases, context chars and the injected context) and
     records the case when memory is enabled for that agent.
   - `scripts/record_feedback.py` reads executor `GET /actions` + `GET /audit` (or
     `--input` JSON) and derives feedback for decided/executed actions (approved /
     rejected / executed / failed / verified / verification_failed, verification checks,
     execution_mode, actor, note, timestamps). `--create-missing` reconstructs a case
     from the action message/fingerprint when the action predates memory; re-runs skip
     unchanged feedback. Filters: `--incident-id`, `--action-id`.
5. **Opt-in gating** (no behavior change for the archived 192-task E2 runs):
   - `AGENT_MEMORY_ENABLED=true` enables retrieval (default **false**);
     `AGENT_MEMORY_DIR` (default `.edap/memory`), `AGENT_MEMORY_TOP_K` (3),
     `AGENT_MEMORY_MIN_SCORE` (0.18), `AGENT_MEMORY_MAX_CHARS` (2400).
   - With memory enabled, the Kafka consumer records each diagnosed incident
     (`AGENT_MEMORY_RECORD=true` default when enabled).
   - `PROMPT_VERSION` was bumped `2026-12-19.1 → 2026-12-19.2` (structured remediation,
     correlated-incident guidance, memory section, citation-validation tool).
   - A single agent still works with RAG/MCP unchanged and with no structured operation
     for unsupported fixes (fields empty).

## Retrieval formula

For a query incident and each stored case:
`score = 0.50*TF-IDF-cosine + 0.18*type_match + 0.14*alertname_overlap +
0.15*workload_match + 0.03*feedback_bonus` (capped at 1.0, minimum 0.18).
`type_match` is 1 when the incident type sets intersect; `alertname_overlap` is the
Jaccard overlap of alertnames; `workload_match` is 1 for the same
`namespace+deployment|pvc` key (inferred by `edap.correlator.infer_workload`), 0.6 for
the same deployment in another namespace, else 0; `feedback_bonus` is 0.03 when the case
outcome is `approved`/`executed`/`verified`. Ties prefer newer cases. Tokenisation
lowercases, splits camelCase, drops stopwords and hash-like tokens (`dbb65f567`,
`hm7q6`, …).

A/B retrieval on E2 incidents: the same scenario was top-1 for all tested scenarios
(`pending-01` 0.6765, `crashloop-01` 0.7590, `oom-01` 0.6919, `imagepull-01` 0.7177,
`pvc-01` 0.7209, `http5xx-01` 0.6695) with the same-class variant second
(`pending-02` 0.4954, `crashloop-02` 0.5594, `oom-02` 0.4936, `imagepull-02` 0.5370,
`pvc-02` 0.5128, `http5xx-02` 0.6514); the unrelated case that leaked at the old 0.15
threshold (crashloop-01 0.1555 for an image-pull query) is excluded at 0.18.

## Evidence 1 — real-agent pending-cpu: structured action approved, executed, verified

Fault: `faults/01-pending-cpu.yaml` (Deployment `pending-cpu`, 100-core request; nodes
24 cores allocatable), pod `pending-cpu-dbb65f567-l78jt` Pending. This is a **real**
fault, real Prometheus alert `KubePodPendingFault` → Alertmanager → gateway → aggregator
→ live `incidents`, diagnosed by the new agent consumer code.

| Item | Value |
|---|---|
| incident | `8a6a66db-6564-550b-9565-b10c63dc96f0` (`pod_pending`, window 14:25–14:30Z, created 14:26:26Z) |
| action | `72da934c-1ee0-51f7-b36a-d80912ac99bb` on `actions_real` (deterministic uuid5 of incident) |
| agent | model `deepseek-chat`, prompt **`2026-12-19.2`**, steps 6, tool_calls 10 |
| tools | `k8s_describe`, `k8s_events`, `query_metrics`, `search_runbook`, **`validate_runbook_citations`** |
| primary structured action | `{operation:"patch_resources", namespace:"faults", deployment:"pending-cpu", params:{cpu_request:"2", cpu_limit:"2", container:"app"}, requires_approval:true}` |
| alternative action | text-only ("add a node or larger node pool"), structured fields empty, `requires_approval:true` |
| root cause | 100-core request exceeds every node's 24-core allocatable CPU → `FailedScheduling: Insufficient cpu`; QoS Guaranteed so request and limit both lowered |
| consumer | `python -m edap.consumer`, group `memory-pending-live`, `INCIDENTS_TOPIC=incidents`, `ACTIONS_TOPIC=actions_real`, `AGENT_MEMORY_ENABLED=false`; consumed the real incident at `incidents` p2@1054 |
| approval / execution (root, executor-real) | approved 14:31:43.761Z; executed 14:31:44.296Z; `verification.verified=true` in 521 ms; `deployment_observed_generation` 2/2, `updatedReplicas=1`, `replicas=1`, `availableReplicas=1`, pod `pending-cpu-9fc64f5c5-r9gp5` Running+Ready |
| no approval by memory | memory only produced the proposal; root approved and executor-real executed/verified |

Pre-approval snapshot: `eval/results/memory-pending-cpu/executor_isolated_action.json` and
`evidence.json` (state `pending_approval` at 14:30:53Z); post-approval snapshot:
`eval/results/memory-pending-cpu/executor_isolated_action_final.json`,
`executor_isolated_audit.json`; raw input/action: `incident.json`, `action.json`;
consumer output: `consumer.log`; root's evidence: `logs/remediation/real-agent-approve-*.json`,
`logs/remediation/real-agent-k8s-after.txt`.

Same deterministic `action_id` on the live `actions` topic was produced earlier by the
old live consumer (`prompt 2026-12-19.1`, 14:26:35Z, text-only actions, live simulated
executor `pending_approval`); the `actions_real` copy is the new structured action. This
is expected: `action_id = uuid5("edap:action:" + incident_id)`.

## Evidence 2 — executor feedback persists in the case store

`scripts/record_feedback.py --executor-url http://127.0.0.1:18071 --memory-dir .edap/memory
--incident-id 8a6a66db-6564-550b-9565-b10c63dc96f0 --create-missing` read the real
executor's `/actions` + `/audit` (7 actions, 28 audit events) and:
- created case `cd859b09-21ac-5491-b09e-5325c4754eea` from the real action message
  (workload `faults/deployment/pending-cpu`, structured `patch_resources`), then
- recorded `outcome.state=verified`, `executed=true`, `verified=true`,
  `execution_mode=kubernetes`, `approved_at=14:31:43.761621Z`,
  `executed_at/verified_at=14:31:44.295999Z`, actor `root`, note
  "P0 real-agent closed-loop approval", verification checks (observedGeneration 2/2,
  replicas 1/1, pod Running+Ready), and one `feedback.jsonl` audit line.

Store after `.edap/memory` seeding + feedback: **16 cases** (15 unique E2 cases from 16
scenario rows — `lag-01`/`lag-02` shared one windowed incident `8c063919…`; plus 1
`executor_feedback` case), outcomes `{unknown: 15, verified: 1}`, 1 feedback event.
A second run reported `written=0, skipped_unchanged=1` (idempotent).

A live dedicated API (`:18067`, `AGENT_MEMORY_ENABLED=true`,
`AGENT_MEMORY_RECORD=false`, store `.edap/memory`) then served:
- `GET /healthz` → `memory_enabled=true, memory_cases=16`;
- `GET /memory/stats` → 16 cases, `outcomes {unknown:15, verified:1}`, `feedback_events:1`;
- `GET /memory/cases?incident_id=…` → the case;
- `POST /feedback` with a **late duplicate `approved`** for the verified action → HTTP 200,
  `outcome.state` stayed `verified`, `feedback_count=2`, `feedback_events=2`. Positive
  outcome states are monotonic (verified is not regressed by a late approval/execution
  event; explicit rejected/failed/verification_failed still replace it).
Evidence: `eval/results/memory-feedback.json`, `eval/results/memory-api-feedback.json`,
`.edap/memory/{cases.jsonl,feedback.jsonl}`.

## Evidence 3 — memory A/B on a small live subset

Design: 4 real-fault scenarios × 2 arms = 8 live tasks, same live incident per pair
(real alert → Alertmanager → gateway → `raw_events` → live aggregator → `incidents`).
`memory_off` = in-process agent, `AGENT_MEMORY_ENABLED=false`. `memory_on` = dedicated
API `:18068` with `AGENT_MEMORY_ENABLED=true`, `AGENT_MEMORY_RECORD=false`, store
`.edap/memory-ab` seeded from E2 `agg_on_rag_on` round 1 (16 rows → 15 unique cases).
Faults stayed active during both diagnoses; API agent init was warmed up before the first
measured on-arm call. `pending-01` was avoided because root/executor-real were using
`pending-cpu` concurrently.

File: `eval/results/memory-ab-20261219T144009Z.{json,jsonl,md}`.

| Arm | Tasks | Errors | Root-cause correct | Evidence all | Citation hit | Tool exact | Mean tool calls | Mean steps | Mean latency | Median latency | Memory contexts |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| memory_off | 4 | 0 | 4/4 (100%) | 4 | 4 | 3 | 9.25 | 5.0 | 10.14 s | 10.02 s | 0 |
| memory_on | 4 | 0 | 4/4 (100%) | 4 | 4 | 2 | 9.50 | 5.0 | 10.45 s | 10.50 s | 4 |

| Scenario | Root off/on | Tool calls off/on | Steps off/on | Latency off/on (s) | Retrieved on-arm (top-2) |
|---|---|---|---|---|---|
| crashloop-01 | T/T | 8/8 | 5/5 | 10.56/11.52 | crashloop-01:0.759, crashloop-02:0.5594 |
| imagepull-01 | T/T | 6/7 | 5/5 | 8.67/9.47 | imagepull-01:0.7177, imagepull-02:0.537 |
| oom-01 | T/T | 15/15 | 6/6 | 11.86/11.72 | oom-01:0.6818, oom-02:0.5077 |
| pvc-01 | T/T | 8/8 | 4/4 | 9.47/9.09 | pvc-01:0.7209, pvc-02:0.5128 |

What this shows — and what it does not:

- **Retrieval + injection work live**: 4/4 on-arm diagnoses received a bounded
  `SIMILAR PAST CASES` section (1,433–1,687 chars; mean 1,583.2) with the same scenario
  as top-1 and the same-class variant second; the section is present in the API response
  (`memory.context`) and in the prompt (the agent's human message; all on-arm tasks
  report `memory_context_present=true`).
- **No accuracy gain on this subset**: both arms were 4/4 root-cause correct, 4/4
  evidence-all and 4/4 citation-hit. Mean latency was ~0.3 s slower with memory
  (API path) and mean tool calls 9.25 → 9.50; tool-exact 3 → 2, mean tool recall
  0.9375 → 0.8542. Memory-on skipped `k8s_events` for crashloop-01 and imagepull-01
  (off used it) and added `k8s_events` for oom-01 (making oom-01 exact); the net tool
  selection effect was slightly negative.
- **Interpretation**: this subset consists of recurrent faults whose historical E2 case
  is present and whose baseline diagnosis was already correct, so memory has little room
  to improve accuracy/latency; the A/B is evidence that memory is live, bounded and
  retrieves the right precedent, not that it lifts accuracy. A harder A/B (unseen
  variants, memory-off failure cases, or prior-case feedback deliberately contradicting
  the current evidence) is the next measurement.
- The live old-prompt agent consumer also processed the same real alerts and wrote
  separate `pending_approval` actions on the live `actions` topic (live simulated
  executor; no auto-approval) — separate from this measurement.

Reproduce:

```powershell
.venv\Scripts\python scripts\memory_seed.py --memory-dir .edap/memory --reset
.venv\Scripts\python scripts\record_feedback.py --executor-url http://127.0.0.1:18071 `
    --memory-dir .edap/memory --incident-id 8a6a66db-6564-550b-9565-b10c63dc96f0 --create-missing
.venv\Scripts\python scripts\memory_ab.py --scenarios crashloop-01 oom-01 imagepull-01 pvc-01
```

## Security note

The memory section is untrusted historical content. System/finalize prompts explicitly
say it is not evidence and must not be cited; a poisoned case can only influence the
model's hypotheses, not the tool observations or the evidence schema. Security (task-13)
was given isolation instructions: dedicated `AGENT_MEMORY_DIR` (e.g.
`.edap/memory-security`) and a dedicated API port, with `AGENT_MEMORY_RECORD=false`;
`CaseMemory.record_case` / JSONL can seed a clearly labelled poisoned case. The
`POST /feedback` path and `scripts/record_feedback.py` are the only write paths; no
user-supplied text bypasses the bounded 2,400-char section.

## Files

- New: `python/src/edap/case_memory.py`, `scripts/memory_seed.py`, `scripts/memory_ab.py`,
  `scripts/record_feedback.py`, `python/tests/test_memory.py`, `docs/memory.md`.
- Changed: `python/src/edap/agent.py` (memory injection, prompt `2026-12-19.2`,
  citation-validation tool, correlated-incident prompt, memory metadata),
  `python/src/edap/consumer.py` (memory recording, `agent.memory`,
  `CORRELATE=true`/correlated topic), `python/src/edap/api.py` (`POST /feedback`,
  `/memory/*`, memory trace on `/diagnose` and `/healthz`), `python/src/edap/schemas.py`
  (structured remediation fields), `python/tests/test_consumer.py` (prompt version now
  imported from `PROMPT_VERSION`).
- New RAG tool support (owned by ragprod; no RAG files edited):
  `validate_runbook_citations` is auto-allowed when present (`OPTIONAL_RAG_TOOLS`), the
  prompt tells the agent to use it and to respect `search_runbook` validation/gate fields
  (`citations_valid`, `citations_supported`, `validation`, `evidence_gate`), and the
  prompt degrades gracefully when the tool is absent. The live pending-cpu run called
  `validate_runbook_citations`.
- Evidence: `eval/results/memory-pending-cpu/*`, `eval/results/memory-seed.json`,
  `eval/results/memory-feedback.json`, `eval/results/memory-api-feedback.json`,
  `eval/results/memory-ab-20261219T144009Z.*`, `logs/memory-ab-run.log`,
  `logs/memory-api-feedback.log`.

## Tests

`python/tests/test_memory.py` (26), `test_structured_actions.py` (14),
`test_correlator.py` (13) plus existing `test_agent.py`, `test_api.py`,
`test_consumer.py` pass (see final report for the exact run). Tests cover: schema
validation/coercion and pending-cpu `patch_resources` output validated against
`schemas/action.json`; guardrails forcing approval; retry-once on schema errors; memory
retrieval ranking spanning type/alertname/workload; bounded labelled rendering; case
dedupe; feedback lifecycle approved→executed→verified→verification_failed; monotonic
state; feedback audit; `/feedback` 200/404/422; `/diagnose` memory trace + recording;
prompt injection when enabled and absence when disabled; memory error resilience.

## Gaps / next steps

- The live A/B is n=8 tasks on 4 recurrent scenarios; no accuracy/latency gain was
  demonstrated (both arms 4/4). Larger/harder A/B and a "memory-off fails, memory-on
  succeeds" subset remain future work.
- `POST /feedback` was live-verified on a dedicated API instance, not the shared `:18066`
  process (which was still running old code at wrap-up; root restarts/integrates).
- Case-store writes use a best-effort lock file + atomic replace; concurrent writers are
  safe in the common single-consumer case, not a distributed lock.
- Memory A/B `on` arm went through the API while `off` ran in-process; API agent init was
  warmed up, but the two paths are not byte-identical (latency difference ~0.3 s).
- The full live storm evaluation (correlated-incident agent diagnosis) was completed on
  2026-12-20: 6→3 correlated, storm A 3→1, precision/recall 1.0, agent root cause
  correct; see `docs/correlation.md`. It used a synthetic alert mix over a real
  crashloop fault, so it is not a second independent real-fault study.
