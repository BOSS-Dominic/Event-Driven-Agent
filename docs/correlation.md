# Multi-alert correlation and storm handling

Status: **correlator + full live storm verified on 2026-12-20** (`scripts/storm_eval.py`,
prompt `2026-12-19.2`): 6 alerts → 6 ungrouped incidents → 3 correlated incidents
(overall −50%); storm workload A **3 alerts → 1 correlated incident** (−66.7%);
pairwise precision/recall/F1 **1.0/1.0/1.0**, group-level exact **true**; the real
agent diagnosed the correlated incident correctly (root cause correct) and proposed
`rollback_deployment`; a real crashloop fault was active during diagnosis. The alert
mix is **synthetic-but-real-gateway** (1 real + 5 synthetic Alertmanager-v4 webhooks
through a dedicated real gateway+aggregator; only `KubePodCrashLoopFault` was really
firing). Real-Kafka replay of historical incidents (5→3, pending-cpu 3→1) is also
retained below. Details and evidence: `eval/results/storm-20261220T085316Z.{json,md}`.

## What this adds

### Correlator (`python/src/edap/correlator.py`, `python -m edap.correlator`)

A real Kafka consumer/producer that groups incidents into correlated incidents:

- **Input**: `INCIDENTS_TOPIC` (default `incidents`), group `CORRELATOR_GROUP_ID`
  (default `correlator`), manual commits, at-least-once.
- **Output**: `CORRELATED_INCIDENTS_TOPIC` (default `correlated_incidents`), key =
  correlated incident id, `acks=all`, idempotent producer.
- **Workload key** (deterministic, no LLM): `namespace + deployment`, where the
  deployment comes from a `deployment`/`deployment_name`/`app.kubernetes.io/name`/
  `k8s_deployment` label or is inferred from the pod name by stripping the ReplicaSet
  hash and pod suffix (`pending-cpu-dbb65f567-hm7q6` → `pending-cpu`). PVC incidents use
  `namespace + persistentvolumeclaim`; when no workload label exists the key falls back
  to `namespace + alertname` (or event type). Examples: `faults/deployment/pending-cpu`,
  `faults/pvc/pvc-pending-no-class`, `unknown/alert/KubeKafkaConsumerLagFault`.
  Different alertnames for the same Deployment (e.g. pending + crashloop + OOM) share a
  key; same alertname for different Deployments does not. This workload key is the
  "same root-cause signal" heuristic (alerts for one workload in one window are assumed
  to share the underlying problem; the agent still diagnoses from live evidence).
- **Window**: `CORRELATION_WINDOW_SECONDS` (default 120 s), anchored on the first
  member's arrival, so a storm straddling a clock boundary still groups. A group is
  emitted when the window elapses (poll `flush_due`), when a later incident for the same
  key falls outside the window, or on graceful shutdown / `--max-seconds N`.
- **Correlated incident**: keeps the base incident shape (`incident_id`, `type` =
  dominant member type, `severity` = max member severity, `fingerprint` =
  `correlated:<group_key>`, `source` = `correlator`, window/first/last seen,
  `event_count` = sum of member event counts, `event` = merged event) and adds an
  additive `correlation` object:
  `correlation_id`, `group_key`, `workload{namespace,kind,target,deployment,pod,pvc}`,
  `alertnames`, `types`, `max_severity`, `event_count`, `member_count`,
  `member_incident_ids`, `members[]` (incident id, type, alertname, fingerprint,
  severity, event_count, first/last seen, event_id, trace_id, namespace, pod,
  deployment, annotations), `grouping{strategy,window_seconds,identity,closed_at}`.
  The merged `event.payload` carries `alertnames`, `correlated_alerts[]`,
  `group_key`, `member_incident_ids`, `member_count`, `event_count` and the
  representative member's labels/annotations.
  `incident_id` is deterministic: `uuid5("edap:correlation:<group_key>:<sorted member ids>")`,
  so a redelivery of the same group produces the same id (downstream dedupe).
- **Offset semantics**: input offsets are committed only when every earlier offset on the
  partition has been emitted (groups are flushed in order); a crash can re-deliver
  incidents and re-emit the same deterministic correlated id. Poison records are skipped
  without blocking commits. In-memory window state is **single-instance**: run one
  correlator per group; a key's members could be split across partitions/instances
  (documented limitation; the live `incidents` topic has 3 partitions and the verified
  replay grouped correctly with one instance).
- **Run**:

  ```powershell
  .venv\Scripts\python -m edap.correlator                    # live: incidents -> correlated_incidents
  .venv\Scripts\python -m edap.correlator --max-seconds 135 --window 120
  ```

  Env: `KAFKA_BOOTSTRAP`, `INCIDENTS_TOPIC`, `CORRELATED_INCIDENTS_TOPIC`,
  `CORRELATOR_GROUP_ID`, `CORRELATION_WINDOW_SECONDS`, `CORRELATOR_AUTO_OFFSET_RESET`
  (default `latest`, so a live correlator does not replay old incidents; use `earliest`
  on a fresh/dedicated topic), `CORRELATOR_RETRY_DELAY_SECONDS`.

### Agent consumer support

- `CORRELATE=true` switches `IncidentConsumer.from_env()` to
  `CORRELATED_INCIDENTS_TOPIC` (default `correlated_incidents`) and a distinct default
  group `agent-correlated` (the generic `agent` group's offsets on `incidents` are never
  reused; an explicit `AGENT_GROUP_ID=agent` is also mapped to `agent-correlated` when
  `CORRELATE=true`).
- `INCIDENTS_TOPIC=correlated_incidents` works too (explicit topic, explicit group).
- The agent prompt (system + finalize) handles correlated incidents: diagnose the ONE
  underlying cause for the group, use the merged labels/members, explain the grouping in
  the summary, produce one diagnosis/one primary remediation, do not diagnose members
  one-by-one, and say so if the members have genuinely different causes. The incident is
  a plain dict to the agent, so extra fields are preserved; `build_action_message`
  carries additive `agent.correlation{group_key,member_count,member_incident_ids,
  alertnames,max_severity,window_seconds}` (outside `schemas/action.json`'s top-level
  `additionalProperties:false`, inside the `agent` object which allows extra fields;
  the Go executor ignores unknown agent fields).
- `schema` note: `schemas/incident.json` has `additionalProperties:false`; a correlated
  incident **extends** that contract with `correlation`, `correlation_id` and
  `source=correlator`. The schema file was outside this task's write scope and was not
  modified; consumers that validate strictly against `schemas/incident.json` should
  allow the additive `correlation` object (root/integration decision).

### Storm evaluation (`scripts/storm_eval.py`)

The full storm run is labelled **synthetic-but-real-gateway storm over a real fault**:

1. Trigger the real `crashloop-01` fault (`faults/03-crashloop-bad-command.yaml`), wait
   for the real `KubePodCrashLoopFault` alert. The real alert payload is copied to the
   storm chain; the real fault stays active for the agent diagnosis.
2. Build 6 alerts: **storm workload A** = 3 alerts for the real `crashloop-bad-command`
   pod (`KubePodCrashLoopFault` real + synthetic `KubePodPendingFault` and
   `KubePodOOMKilledFault`); **control B** = 2 synthetic alerts for another Deployment
   (`other-app`); **control C** = 1 synthetic `KubeKafkaConsumerLagFault` without workload
   labels (fallback key). POST all 6 as Alertmanager-v4 webhooks to a **dedicated real
   `bin/gateway.exe`** (`:18001`, `RAW_TOPIC=storm_raw_<stamp>`) → **dedicated real
   `bin/aggregator.exe`** (`INCIDENTS_TOPIC=storm_incidents_<stamp>`, own Redis prefix)
   → dedicated topics. The live gateway/aggregator/topics are not used for the synthetic
   alerts.
3. `python -m edap.correlator --max-seconds 135` (120 s window) on `storm_incidents_*`
   → `storm_correlated_*`. Expected: **6 alerts → 6 ungrouped incidents → 3 correlated
   incidents**, i.e. storm A **3 → 1**; expected pairwise precision/recall 1.0 and
   group-level exact.
4. Real agent consumer with `CORRELATE=true`, group `memory-storm-agent-<stamp>`,
   `ACTIONS_TOPIC=storm_actions_<stamp>`, `AGENT_MEMORY_ENABLED=false`, diagnoses the 3
   correlated incidents. The storm-workload action is scored against the `crashloop-01`
   rubric + evidence keywords + expected tools; the synthetic-only groups B/C have no
   live evidence and are not scored. The agent's action carries `agent.correlation` and
   `prompt_version=2026-12-19.2`.
5. Writes `eval/results/storm-<stamp>.json` + `.md` (alerts, raw events, incidents,
   correlated incidents, grouping metrics, actions, scoring, cleanup), then deletes the
   crashloop fault, storm topics and Redis prefix. Logs: `logs/storm-<stamp>/`.

Run (paused before execution; ~5–7 min because of the 120 s window + 3 LLM diagnoses):

```powershell
.venv\Scripts\python scripts\storm_eval.py
```

Expected evidence keys: `grouping.pairwise.{precision,recall,f1}`,
`grouping.storm_A` (`alerts: 3, ungrouped_incidents: 3, correlated_incidents: 1`),
`grouping.overall` (`alerts: 6, correlated_incidents: 3`), `agent.root_cause_correct`,
`agent.structured_actions`, `storm_actions`, `cleanup`.

## Evidence that WAS run

### 1. Unit tests (`python/tests/test_correlator.py`, 13 passed)

Cover: pod-name → Deployment inference (`pending-cpu`, `pending-cpu-other`, `vllm`),
workload keys (deployment/pvc/fallback, deployment label wins), 3 alerts for one workload
→ 1 correlated incident with `event_count=3`, `member_count=3`, alertnames, max severity
(`critical`), member ids, merged event, dominant type; different workloads/namespaces not
merged; window boundary (120.0 s still grouped; 120.5 s starts a new group and emits the
previous); deterministic correlation id (same member set); commit bookkeeping (only
offsets before the first unflushed group are committable; poison offsets don't block);
correlated incident can be used as input and keeps its workload key.

### 2. Real-Kafka replay (`scripts/storm_replay.py`)

Real historical incidents copied from the live `incidents` topic to a dedicated topic,
then the real `python -m edap.correlator --max-seconds 20` CLI with a 5 s window:

| Replayed real incident | Type | Workload key | Grouped into |
|---|---|---|---|
| `4cdcb329…` (pending-cpu pod `…-4dc2r`, p1@919) | pod_pending | `faults/deployment/pending-cpu` | 1 correlated incident (`0c7bbb54…`) |
| `a04232d1…` (pending-cpu pod `…-cvwqk`, p2@1053) | pod_pending | `faults/deployment/pending-cpu` | same |
| `8a6a66db…` (pending-cpu pod `…-l78jt`, p2@1054; the real-agent incident) | pod_pending | `faults/deployment/pending-cpu` | same |
| `442716d4…` (crashloop `security-log-injection`) | crashloop_backoff | `faults/deployment/security-log` | separate correlated incident |
| `aeef68a5…` (OOM `k6-load-…`) | oom_killed | `faults/deployment/k6-load-k6-20261219-115611-2` | separate correlated incident |

Result: **5 incidents → 3 correlated incidents**; pending-cpu **3 → 1** with
`event_count=3`, `member_count=3`, `alertnames=["KubePodPendingFault"]`, correlated id
`0c7bbb54-8e9e-599c-8714-8f87ba9d2b78`; pairwise **precision 1.0, recall 1.0**
(3/3 true pairs, no false pairs), **group-level exact = true**; correlator returncode 0,
20.7 s; input/output topics deleted (rc 0). File:
`eval/results/storm-replay-20261219T145650Z.json`. The helper printed a stray aiokafka
shutdown traceback and exited 1 after writing the JSON; the correlator itself exited 0
and the evidence/cleanup are valid.

Labelling: this is a **replay** of real historical incidents (no live fault, no live
alert, no agent diagnosis, one alertname per group, 5 s window) — it verifies real-Kafka
grouping/commit/CLI behaviour and 3→1 by workload, **not** the full synthetic-alert-mix
storm with 3 different alertnames and a correlated-agent diagnosis. Those are what
`scripts/storm_eval.py` adds.

## Evidence 3 — full live storm (2026-12-20, `storm-20261220T085316Z`)

`scripts/storm_eval.py` ran end-to-end on 2026-12-20 08:53–08:58 UTC (prompt
`2026-12-19.2`). It first creates its dedicated Kafka topics (the Compose broker
does not auto-create topics; added after the first attempt failed with gateway 503
"failed to publish event" and recorded as `storm-20261220T084938Z` — that failed
attempt is kept as an honest artifact). Then:

- Real fault `faults/03-crashloop-bad-command.yaml` active (pod
  `crashloop-bad-command-866ff84ffb-kfnd5`, CrashLoopBackOff).
- 6 alerts: storm A = 1 real `KubePodCrashLoopFault` + 2 synthetic (`Pending`,
  `OOMKilled` for the same workload); control B = 2 synthetic for `other-app`;
  control C = 1 synthetic lag alert. All POSTed to a dedicated real `bin/gateway.exe`
  (:18001) → real `bin/aggregator.exe` → `storm_raw_*`/`storm_incidents_*`.
- Ungrouped: **6 incidents**; correlator (120 s window) → **3 correlated incidents**
  (overall **6→3, −50%**); storm A **3→1 (−66.7%)**; grouping:
  `true_pairs=4, predicted_pairs=4, TP=4, FP=0, FN=0`, **precision/recall/F1 =
  1.0/1.0/1.0**, group-level exact **true**.
- Real agent consumer (`CORRELATE=true`, group `memory-storm-agent-<stamp>`)
  diagnosed the 3 correlated incidents. Storm-A result: `root_cause_correct=true`,
  prompt `2026-12-19.2`, action `35357982-…`, structured remediation
  `{operation:"rollback_deployment", namespace:"faults", deployment:"crashloop-bad-command"}`.
  The agent explicitly noted the correlated Pending/OOM alerts were **not** supported
  by current live evidence (pod was Running, no OOMKilled reason), and attributed the
  incident to the bad command/exit-1 CrashLoopBackOff — i.e. it did not blindly
  believe the synthetic alert mix.
- Cleanup: crashloop fault deleted, 5 storm topics deleted (rc 0), storm Redis keys
  deleted, dedicated gateway/aggregator/correlator/consumer stopped. pending-cpu was
  not touched.
- Evidence: `eval/results/storm-20261220T085316Z.json` (80 KB) + `.md`; logs under
  `logs/storm-20261220T085316Z/`; failed first attempt:
  `eval/results/storm-20261220T084938Z.*`.

## Gaps / next steps

- **First storm attempt failed, rerun succeeded**: the 08:49Z run
  (`eval/results/storm-20261220T084938Z.{json,md}`, `errors` non-empty, no
  grouping) failed because the Compose broker does not auto-create topics and
  the dedicated gateway returned 503 "failed to publish event". `storm_eval.py`
  now creates the five dedicated topics before producing; the 08:53Z rerun
  succeeded as documented. The failed artifact is kept for traceability.
- **Live storm done; remaining limits**: the storm is a synthetic alert mix over one
  real crashloop fault (labelled); only one storm workload plus two controls, one
  window; no multi-instance correlator; the agent's correlated-incident run was one
  real LLM diagnosis (plus unit tests), not a repeated evaluation.
- Single-instance in-memory window; no cross-instance state. For multiple correlator
  instances, partition keys would need co-partitioning or external state.
- `schemas/incident.json` now includes the optional `correlation` object (added
  2026-12-20); the correlator output was not re-validated against it in this run —
  add a JSON-schema validation step to `storm_eval.py` as a follow-up.
- Correlated incident `event_count` is the sum of member incident `event_count`; the
  aggregator suppresses repeated notifications within its window, so raw Alertmanager
  deliveries beyond the first per fingerprint are not counted (same limitation as the
  existing 192-task aggregation).
- The synthetic alerts for workload A include alertnames (`pending`, `oom`) that are
  not actually firing; this is deliberate (synthetic-but-real-gateway storm) and
  labelled in the report. In this run the agent correctly relied on live evidence and
  explained the mismatch; a repeat with a different model/prompt could behave
  differently and should be re-checked if the prompt changes.

## Files

- New: `python/src/edap/correlator.py`, `scripts/storm_eval.py`, `scripts/storm_replay.py`,
  `python/tests/test_correlator.py`, `docs/correlation.md`.
- Changed: `python/src/edap/consumer.py` (`CORRELATE=true` / correlated topic / group
  handling; `agent.correlation` metadata in the action message),
  `python/src/edap/agent.py` (correlated-incident prompt guidance + `edap.correlated`/
  `edap.correlation.*` span attributes), `docs/memory.md` (cross-reference).
- Evidence: `eval/results/storm-20261220T085316Z.{json,md}` (full live storm),
  `eval/results/storm-20261220T084938Z.*` (first attempt, gateway 503 before topic
  creation), `eval/results/storm-replay-20261219T145650Z.json` (real-Kafka replay),
  `eval/results/memory-pending-cpu/evidence.json` (single real incident; no
  correlation metadata, as expected).
- Schema: `schemas/incident.json` optional `correlation` object added 2026-12-20.
- Tests: `python/tests/test_correlator.py` (13 passed); `test_consumer.py` covers the
  action message; `test_structured_actions.py` covers the action contract.
