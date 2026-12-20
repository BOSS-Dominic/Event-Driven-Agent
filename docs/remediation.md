# Real Kubernetes remediation closed loop (P0-A)

Status: **implemented and live-verified 2026-12-19** on the kind `aiops` cluster
(k8s v1.37.0) against the Compose Kafka/Postgres stack. This is the opt-in real
execution path: the shipped default remains **simulated** and never talks to
Kubernetes.

What was proven live, with real Kubernetes writes and post-write verification:

| Proof | Action / target | Result |
|---|---|---|
| **Real agent-emitted pending-cpu patch** (memory's live LLM agent, approved by root) | `72da934c-1ee0-51f7-b36a-d80912ac99bb`, `patch_resources` `faults/pending-cpu` cpu 100 -> 2 | `executed`, `verification.verified=true`, verification **521 ms**, pod `pending-cpu-9fc64f5c5-r9gp5` **Running+Ready**, deployment 100-core Pending -> 2-core schedulable. A second text-only advisory in the same action was skipped and reported as such. |
| Script-produced pending-cpu patch (same path, before the agent chain) | `f18c3c6b-4083-4667-b9d1-ce77831e85ac` | `executed`, verified in 1031 ms, pod `pending-cpu-9fc64f5c5-2nq9l` Running; resources became requests/limits `cpu=2, memory=32Mi` |
| OPA deny: replicas above cap | `4099fecf-de88-4130-b08d-ffbd0a86245d` (scale pending-cpu to 5) | HTTP **403** `policy_denied` "params.replicas 5 exceeds the maximum of 3"; state stayed `pending_approval`; no change (replicas stayed 1); audit `policy_denied`; then operator rejected |
| OPA deny: namespace | `060512e8-4333-4b04-9e29-d1f5843fd25a` (scale `kube-system/coredns` to 1) | HTTP **403** `namespace "kube-system" is not allowed; allowed namespaces: ["faults"]`; coredns replicas stayed 2; then rejected |
| OPA deny: CPU cap | `68884ad9-2570-4989-ac86-0387e4a82ce7` (patch cpu_request 50) | HTTP **403** `params.cpu_request "50" exceeds the maximum of 8 CPU`; then rejected |
| `scale_deployment` | `7329243d-884d-4891-bfff-579e93a176c9` scale `faults/scale-test` 1 -> 2 | `executed`, verified in 2152 ms; `2/2 matching Running+Ready pods`; audit detail includes `operations=[scale_deployment]` |
| `rollback_deployment` | `0d1e7cb2-6313-4fd3-8a77-e21bcb01640f` rollback `faults/rollback-test` after a bad v2 (`nginx`-style image not found) | `executed`, verified in 302 ms; `rollback_template_restored: template matches revision 1`; bad RS scaled to 0; good pod Running; `rollbacks_total 1`, `rollback_rate 0.25` (1 rollback / 4 verified ops) |
| Approval console + bearer auth | `:18072` token instance, dedicated `actions_auth_real` / `executor-real-auth` / `edap_remediation_auth` | `/ui` 401 without token, 401 with wrong token, 200 with `?token=` bootstrap; API reads/writes 401 without/with wrong bearer and 200 with valid bearer; Playwright click on **Approve & execute** in the console produced `executed` + `verification=verified`; committed screenshot [docs/images/remediation-approval-ui.png](images/remediation-approval-ui.png) |
| Notification webhook | local sink `scripts/remediation/notify_sink.py` on `:19096` | 15+ Slack-compatible POSTs captured: pending/executed for every action (incl. real-agent `72da934c`), pending for denied actions; rejected actions are not notified; sink 500 does not affect state (unit test) |
| Metrics | `:9107` (isolated) | `operations_total{...verified}` patch 2 / scale 1 / rollback 1, `policy_denied_total 3`, `verification_seconds_count 4` (sum 4.006 s), `mttr_seconds_count 4` (sum 72.99 s), `rollbacks_total 1`, `rollback_rate 0.25`; captured in `logs/remediation/final-metrics.txt` |
| RBAC least privilege | rendered `executor-rbac.yaml` applied to kind | `kubectl auth can-i`: patch/update deployments + get replicasets + list pods in `faults` -> **yes**; patch deployments in `kube-system`/`monitoring`/`default` -> **no**; create/delete deployments in `faults` -> **no**; get secrets -> **no**; list pods in `kube-system` -> **no** (`logs/remediation/rbac-can-i.txt`) |

**Committed evidence snapshot:** [`eval/results/remediation-2026-12-19/`](../eval/results/remediation-2026-12-19/README.md)
contains the reviewable artifacts (real-agent action/approve/final + K8s state,
script pending/deny/scale/rollback responses+audit, metrics, RBAC `can-i`,
auth matrix and UI screenshot `docs/images/remediation-approval-ui.png`). It
includes no tokens or `.env` secrets. Originals remain under gitignored
`logs/remediation/` together with executor/notify logs and the local test token
(not committed).

## Scope and defaults

- `EXECUTOR_BACKEND=simulated` (default): unchanged behaviour, no Kubernetes
  client, no policy file read, no RBAC needed. All existing executor tests pass
  unchanged (plus 109 executor / 7 policy tests now in total).
- `EXECUTOR_BACKEND=kubernetes`: opt-in real backend. Requires
  `EXECUTOR_POLICY_PATH` (default `deploy/policies/remediation.rego`),
  `EXECUTOR_ALLOWED_NAMESPACES` (default `faults`) and a kubeconfig /
  in-cluster ServiceAccount. Startup fails (never silently falls back) if the
  backend name is invalid, the Rego policy is missing/malformed, no namespace
  is allowed, or the Kubernetes client config cannot be built.
- Policy is the authorization authority and is **always** evaluated before any
  Kubernetes write. It is fail-closed: an OPA evaluation error returns 500
  without a write; a missing evaluator in kubernetes mode is treated as a
  denial (`policy_denied`, 403) — see
  `TestKubernetesBackendFailsClosedWithoutPolicyEvaluator`.
- Only the three structured operations are executable. Text-only suggestions
  (`operation == ""`) remain simulated-only; under the Kubernetes backend they
  are refused by the policy (or skipped and reported when they accompany a
  structured operation in the same diagnosis — as happened in the real-agent
  action `72da934c`, whose second advisory action was reported as
  `skipped: text-only suggestion is not executable by the kubernetes backend`).

## Structured contract (`schemas/action.json`)

`ProposedAction` gained optional `operation`, `namespace`, `deployment`,
`params`:

| operation | params | executor effect |
|---|---|---|
| `scale_deployment` | `{replicas}` (int 0..3, policy cap) | JSON merge patch of `apps/v1 Deployment.spec.replicas` |
| `rollback_deployment` | `{to_revision?}` (int >= 1) | restore the pod template of a previous ReplicaSet revision (rollout-undo semantics); default target is `current-1` |
| `patch_resources` | `{container?, cpu_request?, cpu_limit?, memory_request?, memory_limit?}` (Kubernetes quantity strings) | strategic-merge patch of the named container's `resources.requests/limits`; empty `container` is accepted only when the Deployment has exactly one container |

Parsing is deliberately lenient about the *values* of operation/namespace/
deployment/params: unknown operations, missing targets and out-of-range values
must parse so the OPA policy can deny them as `403 policy_denied` + audit,
rather than being dead-lettered as poison. JSON types are still enforced
(e.g. `replicas: "two"` or params not an object -> poison/DLQ). Non-empty
`action` and all existing contract requirements are unchanged.

## Real backend (`internal/executor/kube.go`)

`KubernetesExecutor` implements the existing `Executor` interface and is built
in `cmd/executor` by `buildExecutor`; it is never constructed for the default
simulated backend.

- **Client**: client-go (`kubernetes.NewForConfig`), config resolution order
  `KUBECONFIG` -> in-cluster ServiceAccount -> default kubeconfig. The config
  source name is logged, never kubeconfig content. The narrow `kubeAPI`
  interface (get/patch Deployment, list RS/pods, server version) has a real
  client-go implementation and a deterministic in-memory fake for unit tests.
- **scale_deployment**: merge patch `{"spec":{"replicas":N}}`.
- **patch_resources**: validates every quantity with
  `resource.ParseQuantity` *before* the write (non-negative), resolves the
  container, then strategic-merge patches. Memory unchanged unless supplied.
- **rollback_deployment**: lists ReplicaSets by the Deployment selector,
  filters `metav1.IsControlledBy`, reads the `deployment.kubernetes.io/revision`
  annotation (deployment, falling back to max RS revision), picks
  `to_revision` or `current-1`, rejects current/missing/above-current targets
  with a message listing available revisions, and applies a JSON patch that
  replaces `/spec/template` with the target RS template **minus the
  controller-owned `pod-template-hash` label** (and revision annotation). The
  Deployment controller then assigns the new revision/hash itself. Note: the
  apps/v1 rollback subresource was removed from Kubernetes; this is the same
  mechanism `kubectl rollout undo` uses.
- **Verification** (bounded by `EXECUTOR_VERIFY_TIMEOUT`, default 60s; poll
  `EXECUTOR_VERIFY_POLL_INTERVAL`, default 250ms; measured duration stored as
  `verification.duration_ms`):
  1. `deployment_observed_generation`: `status.observedGeneration >= generation` after the write;
  2. `deployment_updated_replicas`: `status.updatedReplicas == desired`;
  3. `deployment_replicas`: `status.replicas == desired` (also catches leftover old pods);
  4. `deployment_available_replicas`: `status.availableReplicas >= desired`;
  5. `rollback_template_restored` (rollback only): deployment template spec+labels
     deep-equal the target revision template;
  6. `pods_running_ready`: at least `desired` pods matching the Deployment
     selector are Running + Ready=True and match the expected template
     (container images always; requests/limits too for `patch_resources` and
     `rollback`, compared by quantity value). For `replicas=0`, no active pods
     remain.
  - **Verification failure is explicit**: the executor returns a result with
    `verification.verified=false`, `rollback_needed=true` and the failing checks
    (no error). The service persists the action as `failed` with
    `failure_reason="verification failed: ..."`, keeps `execution` and
    `verification` attached, and never marks it executed. A repeated approve
    returns `already_failed` and does **not** retry the write.
  - **Hard apply errors** are returned as errors; if a previous operation in the
    same action already mutated the cluster, the partial result carries
    `rollback_needed=true`. Validation errors before any write carry
    `rollback_needed=false`.
  - Verification is detached from HTTP client cancellation with its own bounded
    timeout so a disconnected client cannot cause a write to go unrecorded
    mid-verification. The approval HTTP `WriteTimeout` is raised to
    `verify_timeout + 15s` when the backend is kubernetes (30s default for
    simulated).
- **Target validation** (before any API call): namespace/deployment must be
  DNS-1123 labels; empty namespace/deployment produce a failed step/error. The
  OPA policy is still the authorization authority.

## OPA policy (`deploy/policies/remediation.rego`, package `edap.remediation`)

Real Rego evaluated by the real OPA evaluator (`github.com/open-policy-agent/opa`
v1.23.3, `github.com/open-policy-agent/opa/v1/rego`; query
`data.edap.remediation.decision`). Nothing is re-implemented in Go: Go builds
the input, passes the allowed namespaces and fixed safety caps, and fails closed.
The file is self-contained for standalone checks:
`opa eval -d deploy/policies/remediation.rego 'data.edap.remediation.decision' -i input.json`.

Rules (all violations are collected with human-readable reasons; `allow` is
true only when there are none):

| Rule | Decision |
|---|---|
| Operation | Only `scale_deployment`, `rollback_deployment`, `patch_resources`. Unknown or empty operation denied (text-only suggestions therefore denied for real execution). |
| Namespace | Must be in `allowed_namespaces` (Go passes `EXECUTOR_ALLOWED_NAMESPACES`, default `["faults"]`). `kube-system`, `monitoring`, `default`, any other namespace, or empty -> denied. |
| Target | `deployment` required and a valid DNS-1123 label (<=63 chars). |
| Replicas | `scale_deployment` requires integer `replicas` in `[0, 3]`; missing, non-integer, negative or >3 denied. |
| CPU | `cpu_request` / `cpu_limit` valid non-negative Kubernetes quantities via OPA `units.parse` ("500m" -> 0.5); request and limit each `<= 8` cores; request must not exceed limit when both given. |
| Memory | `memory_request` / `memory_limit` valid non-negative quantities via OPA `units.parse_bytes`; each `<= 8Gi` (8589934592 bytes, so `8192Mi` is allowed and `9Gi` is denied); request must not exceed limit when both given. |
| patch_resources | At least one of `cpu_request`, `cpu_limit`, `memory_request`, `memory_limit`; optional `container` must be a DNS-1123 label when given. |
| rollback_deployment | Optional `to_revision` must be an integer >= 1. |

Configuration: `EXECUTOR_POLICY_PATH` (default `deploy/policies/remediation.rego`)
and `EXECUTOR_ALLOWED_NAMESPACES` (comma-separated, default `faults`). Caps are
fixed in `internal/policy.DefaultLimits()` and mirrored as Rego defaults.
`internal/policy/policy_test.go` loads the real Rego file and covers allow and
deny cases (namespaces, ops, replicas, CPU/memory caps, boundaries `8`/`8Gi`/
`8192Mi`, invalid/negative quantities, request>limit, missing params/target,
invalid container, rollback revisions, configurable namespaces, malformed
policy -> load error, custom limits).

Gate placement (`internal/executor/service.go`):
- Manual approve: policy evaluated inside the state transaction **before** the
  `approved` transition and before any write. Deny -> audit `policy_denied`,
  state stays `pending_approval`, HTTP **403** `{"error":"policy_denied",
  "reasons":[...],"policy":"edap.remediation","state":"pending_approval"}`.
  Nothing is written; the operator can retry (denied again, audited again) or
  reject (200). The 403 reasons are read back from the committed audit row.
- Auto-approve path (`requires_approval=false` or `EXECUTOR_AUTO_APPROVE=true`):
  the policy still gates; a denied automatic action is parked in
  `pending_approval` with a `policy_denied` audit row and a pending
  notification (approval later is denied again; reject closes it).
- Recovery path for a row stuck in `approved`: policy is re-checked before the
  write so an old approval cannot bypass a current denial.
- Denials never produce an execution; `edap_executor_operations_total`,
  executions and MTTR are untouched; `edap_executor_policy_denied_total`
  increments once per denied approve attempt (and once for an auto-denied
  ingest).

## Approval console, auth and notifications

### Console (`GET /ui`)

Embedded vanilla HTML/JS (`internal/executor/ui.html`, served from the binary,
no external assets). It shows:
- pending actions with diagnosis root cause, status/confidence, evidence,
  proposed operations/namespace/deployment/params, action text/target/reason;
- **Approve & execute** / **Reject** buttons and an optional decision note
  (approver name from the header input);
- recent executed/failed/rejected actions with execution mode, step results,
  failure reason and the full verification panel (pass/fail checks, duration,
  rollback-needed);
- the audit trail (event, action, actor, time, key detail fields such as
  execution_mode, operation, reasons, verified, mttr, rollback, duration);
- backend/auth badges from `/healthz`; auto-refresh every 10s (paused while a
  decision is in flight); a banner reports 403 `policy_denied` reasons.
Screenshot of the live console: `logs/remediation/ui-pending-fixed.png` (token
instance; pending card with root cause/evidence, executed cards with
verification checks, audit trail).

### Auth (`EXECUTOR_API_TOKEN`)

Default unset -> **no auth** (historical local/Compose behaviour; `deploy/compose.yml`
is unchanged and keeps no token, so the normal stack remains local-only). Do not
expose `:18070` publicly.

When `EXECUTOR_API_TOKEN` is set (compose users can add it to the executor env;
Helm reads it from the existing Secret key `executorApiToken`):
- `Authorization: Bearer <token>` required on `POST /actions/{id}/approve`,
  `POST /actions/{id}/reject`, `GET /actions`, `GET /actions/{id}`, `GET /audit`
  and `GET /ui`; `GET /healthz` stays open for kubelet probes; the metrics
  listener (`:9106`) is separate and unauthenticated for Prometheus.
- Missing/wrong token -> `401 {"error":"unauthorized",...}` with
  `WWW-Authenticate: Bearer`; constant-time comparison; no state change or
  audit row; the token is never echoed or logged.
- `GET /ui?token=<token>` is accepted once for browser bootstrap; the console
  stores it in `localStorage`, strips the query from the URL, and sends the
  bearer header on its API calls. Data APIs do **not** accept `?token=` (tested:
  `GET /actions?token=...` and `POST approve?token=...` -> 401).
- Unauthenticated `/ui` returns a small HTML "Token required" hint (no JSON
  token probing); unauthenticated API calls return the JSON 401.

Live matrix (`logs/remediation/auth-matrix-unauthorized.txt`, `auth-approve.txt`):
`/healthz` 200; `/ui` 401/401/200; `/actions` 401/401/200; `/audit` 401; no-auth
approve 401; wrong-bearer approve 401; wrong-bearer reject 401; state after all
unauthorized attempts still `pending_approval`; valid-bearer approve 200
`executed` + verified.

### Notifications (`EXECUTOR_NOTIFY_WEBHOOK_URL`)

Optional; empty disables. On each committed lifecycle state the service POSTs
a Slack-compatible JSON body (`{"text": "...", ...}` plus `event`, `action_id`,
`incident_id`, `state`, `execution_mode`, `root_cause`, `summary`,
`operations`, `verification`, `failure_reason`, `rollback_needed`, `source`,
`sent_at`) to the URL:
- `pending_approval` on ingest (manual, or auto-denied parked pending);
- `executed` after a verified execution;
- `failed` after an execution error or verification failure (with
  `rollback_needed=true` and the failure reason in text).

Rejected actions are not notified (operator-driven). Delivery is best-effort:
a non-2xx or transport failure is logged and never changes the committed state
or the approval response. The webhook URL is treated as a secret: it is never
logged and transport errors are reported with the URL redacted. The test sink
is `scripts/remediation/notify_sink.py` (stdlib HTTP server writing JSONL to
`logs/remediation/notify.jsonl`), used live for 15+ payloads including the
real-agent `72da934c` pending+executed pair.

## Metrics, audit and MTTR / rollback rate

New Prometheus series (own registry, `METRICS_ADDR`, default `:9106`; captured
for the isolated instance on `:9107`):

| Metric | Type / labels | Meaning |
|---|---|---|
| `edap_executor_operations_total` | counter `{operation,result}` | `operation` in `scale_deployment`, `rollback_deployment`, `patch_resources`, `text`; `result` in `verified`, `verification_failed`, `failed`, `simulated`. All combinations pre-created at zero. A mixed action's text-only advisory is not counted as an operation in kubernetes mode. |
| `edap_executor_policy_denied_total` | counter | OPA denials (no write performed; state stayed pending). |
| `edap_executor_verification_seconds` | histogram (0.1s..120s buckets) | Post-write verification duration; observed for verified and verification-failed attempts (not for hard apply errors that never reached verification). |
| `edap_executor_verification_failures_total` | counter | Verification failures (action persisted `failed` with `rollback_needed=true`). |
| `edap_executor_mttr_seconds` | histogram (5s..7200s buckets) | **Proxy MTTR**: `action created_at` (the agent's proposal timestamp in the original action message; ingest time if absent) -> verified execution time. Only verified real executions are observed (never simulated, failed or verification-failed). |
| `edap_executor_rollbacks_total` | counter | Verified `rollback_deployment` operations on the real backend. Failed/verification-failed rollbacks are not counted as rollbacks. |
| `edap_executor_rollback_rate` | gauge 0..1 | `verified rollbacks / verified real operations` (updated after each verified real operation; 0 when none). Live run: 1 rollback / 4 verified operations = `0.25`. |

Rollback rate can equivalently be queried as
`rate(edap_executor_rollbacks_total[1h]) / rate(edap_executor_operations_total{operation!="text",result="verified"}[1h])`;
the gauge is the process-lifetime ratio. MTTR uses the message `created_at`
(agent proposal time), so it includes agent diagnosis + human wait + execution +
verification — a proxy for detection-to-remediation, not pure execution time.
Per-process counters reset on restart; `edap_executor_actions_current` is
rehydrated from Postgres at startup (`RefreshGauges`).

Existing series are unchanged (`edap_executor_actions_total/current`,
`duplicates_total`, `approvals_total`, `executions_total`, `dead_letters_total`,
`retries_total`).

Audit additions (append-only `executor_audit`, detail JSONB; **no schema
migration** was needed: verification/execution-mode live inside the existing
`execution` JSONB and are promoted on read):

- New event `policy_denied` (actor `policy`; from/to = state where denied, i.e.
  `pending_approval -> pending_approval` on an approve attempt, or
  `proposed -> proposed` before the auto-denied action is parked pending).
  Detail: `policy`, `allow=false`, `evaluated`, `decisions[]` (per-operation
  operation/namespace/deployment/allow/reasons), `reasons[]`, `targets[]`
  (targets with params; `[]` for text-only), `execution_mode=kubernetes`,
  `operation`. `GET /audit?event=policy_denied` works.
- `approved` audit in kubernetes mode adds `execution_mode` and `policy`
  (allow/evaluated/decisions) alongside the existing `source`/`note`.
- `executed` audit in kubernetes mode adds: `execution_mode`, `result`,
  `summary`, `action_count`, `operations`, `policy`, `verification` (verified,
  rollback_needed, summary, duration_ms, checks, verified_at),
  `verification_verified`, `verification_duration_ms`, `rollback_needed`,
  `duration_ms` (execution duration), `rollback=true` for rollback operations,
  and on verified execution `mttr_seconds` + `action_created_at`.
- `failed` audit adds `execution_mode`, `duration_ms`, `verification`,
  `rollback_needed`; on verification failure the `error` is
  `verification failed: ...` and `verification.verified=false`,
  `verification.rollback_needed=true`; on hard error the executor's `error` is
  kept. Simulated audit detail keeps its historical keys plus
  `execution_mode`/`duration_ms`.
- Action record (`GET /actions`, `GET /actions/{id}`) now exposes top-level
  `verification` and `execution_mode` (promoted from `execution` so Postgres
  rows persisted before this change need no migration), and list actions
  therefore returns verification. `proposed_actions[]` carries the structured
  fields.

## Helm / RBAC

- `deploy/helm/edap/templates/executor-rbac.yaml` (new): guarded by
  `executor.rbac.create` (default **false**): ServiceAccount
  `edap-executor` in the release namespace, Role + RoleBinding in
  `executor.rbac.targetNamespace` (default `faults`) with only
  `apps/deployments`, `apps/replicasets`: `get,list,watch,patch,update` and
  `core/pods`: `get,list,watch` (verification needs pod reads; no pod writes).
  No cluster-wide role, no create/delete, no secrets, no exec. Plus the
  policy ConfigMap `edap-remediation-policy` rendered from
  `files/policies/remediation.rego` when `executor.backend=kubernetes` and
  `executor.policy.existingConfigMap` is empty (sync the copy with
  `scripts/remediation/sync-helm-policy.ps1`; same pattern as the migrations
  copy).
- `deploy/helm/edap/values.yaml`: new `executor.*` keys — `backend`
  (`simulated` default), `policyPath`, `allowedNamespaces`, `verifyTimeout`,
  `verifyPollInterval`, `notifyWebhookURL`, `apiTokenSecretKey` (reads the
  existing Secret key, optional), `serviceAccountName`, `rbac.create`,
  `rbac.targetNamespace`, `policy.existingConfigMap`.
- `deploy/helm/edap/templates/workloads-go.yaml`: minimal additive change to
  the **executor section only** (approved by root): `serviceAccountName` when
  `executor.rbac.create` (or `executor.serviceAccountName`); env
  `EXECUTOR_BACKEND` always (default `simulated`); `EXECUTOR_POLICY_PATH`,
  `EXECUTOR_ALLOWED_NAMESPACES`, `EXECUTOR_VERIFY_TIMEOUT`,
  `EXECUTOR_VERIFY_POLL_INTERVAL` and the policy volume/mount **only** when
  `executor.backend=kubernetes`; optional `EXECUTOR_NOTIFY_WEBHOOK_URL` and
  optional `EXECUTOR_API_TOKEN` (secretKeyRef `optional: true`) when
  configured. No other template or `values-prod.yaml` was edited.
- Validated statically: `helm lint deploy/helm/edap` -> 0 failed; default
  `helm template` renders `EXECUTOR_BACKEND=simulated`, no policy config/env,
  no executor SA/RBAC, no policy mount; real-mode render
  (`--set executor.backend=kubernetes --set executor.rbac.create=true ...`)
  renders SA/Role/RoleBinding (faults), policy ConfigMap, env + mount + pod
  `serviceAccountName: edap-executor`. Rendered RBAC applied to kind and
  checked with `kubectl auth can-i` (results above). Render outputs:
  `logs/remediation/helm/{default,real,executor-rbac}.yaml`.
- **Not live-tested**: installing the chart with the real backend in kind (the
  live run used the host binary + admin kubeconfig, exactly like the existing
  executor acceptance). The RBAC needed by the real backend was verified with
  `auth can-i`, and the policy ConfigMap was applied; an in-cluster rollout of
  the real backend remains a follow-up (see Gaps).

## Files

New/changed in this workstream (other teammates' files are untouched):

- `internal/policy/policy.go`, `internal/policy/policy_test.go` — OPA evaluator + tests.
- `deploy/policies/remediation.rego` — the real Rego policy.
- `internal/executor/action.go` — structured fields, `ActionParams`, lenient parsing helpers.
- `internal/executor/record.go` — `ExecutionMode`, `VerificationResult`, `VerificationCheck`, outcomes.
- `internal/executor/remediation.go` — policy gate, audit rendering, execution metrics, MTTR helper.
- `internal/executor/kube.go` — Kubernetes backend + verification + rollback.
- `internal/executor/simulate.go` — simulated mode metadata, mode reporter.
- `internal/executor/service.go` — gate placement (manual/auto/recovery), failure/verification persistence, notifications.
- `internal/executor/http.go`, `internal/executor/ui.html` — console, bearer auth, 403 policy response, healthz backend fields.
- `internal/executor/notify.go` — Slack-compatible webhook notifier.
- `internal/executor/metrics.go` — new metrics + rollback-rate gauge.
- `internal/executor/memory.go`, `internal/executor/postgres.go` — clone/promote verification & execution_mode (no migration).
- `internal/audit/audit.go`, `internal/audit/audit_test.go` — `policy_denied` event (vocabulary test updated).
- `cmd/executor/main.go`, `cmd/executor/backend_test.go` — env wiring, backend/policy/notifier/auth construction, startup validation, write timeout.
- Tests: `internal/executor/{kube,remediation,notify,http_auth,structured_action,metrics_remediation}_test.go`.
- `deploy/helm/edap/templates/executor-rbac.yaml`, `deploy/helm/edap/templates/workloads-go.yaml` (executor section only), `deploy/helm/edap/values.yaml`, `deploy/helm/edap/files/policies/remediation.rego`.
- `scripts/remediation/`: `start_isolated_executor.ps1`, `publish_action.py`, `notify_sink.py`, `ui_screenshot.py`, `cleanup.ps1`, `sync-helm-policy.ps1`, `manifests/{scale-test,rollback-v1,rollback-v2,auth-test}.yaml`.
- `go.mod`/`go.sum`: `github.com/open-policy-agent/opa v1.23.3` (+ transitive deps).

## Running the isolated real executor

Isolation: dedicated topic `actions_real` (3 partitions) + DLQ `dead_letter_real`,
consumer group `executor-real`, Postgres database `edap_remediation`, HTTP
`:18071`, metrics `:9107`. The live `actions` topic / `executor` group / `edap`
database are never consumed or written. (Auth/UI instance: `actions_auth_real` /
`executor-real-auth` / `edap_remediation_auth` / `:18072` / `:9108`.)

```powershell
# 0) once: build the binary (Go 1.27 on PATH; caches on I:)
$env:GOCACHE='I:\edap-go-cache\gocache'; $env:GOMODCACHE='I:\edap-go-cache\gomodcache'
go build -trimpath -o bin\executor-real.exe ./cmd/executor

# 1) local notification sink (optional)
.venv\Scripts\python.exe scripts\remediation\notify_sink.py --port 19096 --out logs\remediation\notify.jsonl

# 2) ensure topics + DB and start the isolated executor in the background
powershell -File scripts\remediation\start_isolated_executor.ps1 -Background `
  -NotifyWebhook http://127.0.0.1:19096/webhook
# -> health: http://127.0.0.1:18071/healthz (execution_mode=kubernetes, kubernetes=ok)
# -> pid logs\remediation\executor.pid; log logs\remediation\executor.log

# or run it in the foreground with explicit env:
#   KAFKA_BOOTSTRAP=localhost:29092 ACTIONS_TOPIC=actions_real GROUP_ID=executor-real
#   DLQ_TOPIC=dead_letter_real POSTGRES_DSN=postgres://edap:edap@localhost:5433/edap_remediation?sslmode=disable
#   EXECUTOR_MIGRATIONS_DIR=deploy/postgres/migrations HTTP_ADDR=:18071 METRICS_ADDR=:9107
#   EXECUTOR_BACKEND=kubernetes EXECUTOR_POLICY_PATH=deploy/policies/remediation.rego
#   EXECUTOR_ALLOWED_NAMESPACES=faults EXECUTOR_VERIFY_TIMEOUT=60s
#   EXECUTOR_VERIFY_POLL_INTERVAL=250ms EXECUTOR_AUTO_APPROVE=false
#   [EXECUTOR_API_TOKEN=...] [EXECUTOR_NOTIFY_WEBHOOK_URL=...]
#   bin\executor-real.exe

# 3) publish a script-produced structured action (real Kafka producer)
.venv\Scripts\python.exe scripts\remediation\publish_action.py --scenario pending-cpu --topic actions_real
# scenarios: pending-cpu, patch-memory, scale, scale-zero, rollback, rollback-rev1,
#            deny-replicas, deny-namespace, deny-cpu, deny-missing, deny-text-only, auth, verify-fail
# --from-file <captured agent action JSON> republishes a real agent-emitted action.

# 4) approve / reject (or use http://127.0.0.1:18071/ui)
curl.exe -sS -X POST http://127.0.0.1:18071/actions/<id>/approve -H "Content-Type: application/json" -d '{"approver":"alice","note":"..."}'
curl.exe -sS http://127.0.0.1:18071/actions/<id>
curl.exe -sS "http://127.0.0.1:18071/audit?action_id=<id>"
curl.exe -sS http://127.0.0.1:9107/metrics
```

For the real-agent chain: produce the agent action to `actions_real` (or use
`publish_action.py --from-file` with a captured message), approve at
`http://127.0.0.1:18071/actions/<id>/approve` (or `/ui`), then inspect
`verification` on the action and the `executed` audit row. The real-agent action
`72da934c-1ee0-51f7-b36a-d80912ac99bb` was approved this way by root.

Auth-enabled instance (separate ports/topic/DB; token from a file so it is not
on the command line):

```powershell
powershell -File scripts\remediation\start_isolated_executor.ps1 -Background `
  -HttpPort 18072 -MetricsPort 9108 -Topic actions_auth_real -Group executor-real-auth `
  -Database edap_remediation_auth -ApiTokenFile logs\remediation\auth-test-token.txt `
  -NotifyWebhook http://127.0.0.1:19096/webhook
curl.exe -sS -o NUL -w "%{http_code}\n" http://127.0.0.1:18072/actions          # 401
curl.exe -sS -H "Authorization: Bearer $(Get-Content logs\remediation\auth-test-token.txt)" http://127.0.0.1:18072/actions
```

For the real-agent chain, `EXECUTOR_VERIFY_TIMEOUT` defaults to 60s; the
pending-cpu patch against nginx on kind verified in 0.5-1.0s.

## Verification / tests

- `go test ./...` -> all repo packages pass (executor 109 PASS / 0 FAIL,
  policy 7 PASS / 0 FAIL, all pre-existing packages green).
- `go vet ./...` -> exit 0; `gofmt -l cmd/executor internal/executor internal/policy internal/audit`
  -> no output; `go build ./...` -> exit 0.
- New tests cover: OPA allow/deny table (real Rego), lenient structured parsing
  + wrong-type poison, Kubernetes scale/patch/rollback verification on an
  in-memory fake cluster (including target validation, invalid quantities
  before write, missing/current/above-current/absent rollback revisions,
  rollback template restoration and pod-template-hash stripping, scale-to-zero,
  partial multi-op failure, verification timeout -> `verified=false` +
  `rollback_needed=true`, hard apply error, text-only refusal/skip),
  service-level policy gate placement (manual, auto, recovery, fail-closed
  without evaluator, mixed-op whole-action denial, simulated backend still
  skips policy), verification-failure persistence (failed, never executed, no
  MTTR, no rollback count, terminal failed), metrics/rollback-rate formulas,
  auth matrix (401/200, query-token only on `/ui`, token not echoed), UI asset
  content/no external assets, healthz kubernetes degradation, webhook payload
  shape/redaction/failure-does-not-change-state, notifications only on
  pending/executed/failed, backend selection/startup validation.
- Live evidence is listed at the top and under `logs/remediation/`.
- Helm: lint + default/real `helm template`; RBAC `auth can-i` matrix.

## Limitations and gaps

- **Live in-cluster real backend not run.** The real closed loop ran with the
  host binary using the kind admin kubeconfig (same pattern as the existing
  executor acceptance). The chart renders the least-privilege RBAC + policy
  ConfigMap and the RBAC was verified with `kubectl auth can-i`, but no
  `helm upgrade` with `executor.backend=kubernetes` was performed (the live
  `edap` release was intentionally left untouched). `values-prod.yaml` was not
  edited (cloud teammate's scope); wiring `backend=kubernetes` + `rbac.create=true`
  there is a follow-up.
- **Verification-failure path is unit-tested, not live-tested.** A real live
  failure needs a 60s timeout or a deliberately unschedulable rollback target;
  the timebox ended before the `verify-fail` drill could run. The service path
  is covered by `TestVerificationFailurePersistsFailedWithRollbackNeeded`,
  `TestVerificationFailureRollbackNotCountedAsRollback` and the fake-cluster
  `TestKubernetesExecutorVerificationFailureIsExplicit`.
- **`to_revision` explicit rollback is unit-tested only**; the live rollback
  used the default previous-revision target (revision 2 -> 1).
- **Rollback change-cause history** follows the Deployment controller's reuse
  of the target ReplicaSet: after the live rollback the deployment revision
  became 3 with the restored template, and `kubectl rollout history` showed
  revisions 2 and 3 (revision 1's ReplicaSet was reused and no longer listed as
  a separate history entry). Template restoration and pod health are verified;
  `kubectl rollout undo` has the same ReplicaSet-reuse behaviour.
- **Approval holds a Postgres row lock for the whole write + verification**
  (existing transaction design). A 60s verification timeout can hold the action
  row lock that long; other actions are unaffected. A cancellation after a
  Kubernetes write but before DB commit can leave an unrecorded write (the
  existing executor's documented "no outbox" limitation); verification itself is
  detached from client cancellation and bounded. An outbox/claim design remains
  a follow-up.
- **UI fix rebuild:** the binary running on `:18071` was started before the
  pending-card diagnosis-rendering fix; its API/audit/verification/metrics are
  final, but pending cards on its `/ui` show an empty root cause. The fix is in
  source and in `bin\executor-real-new.exe`; the `:18072` auth instance was
  restarted on the new binary and `logs/remediation/ui-pending-fixed.png` shows
  the corrected console. Rebuild/restart `:18071` with
  `scripts/remediation/start_isolated_executor.ps1 -Build` to pick it up
  (restart resets per-process counters; the evidence snapshot is
  `logs/remediation/final-metrics.txt`).
- **No executor metrics dashboard/scrape change** (Grafana/Prometheus configs
  are outside this workstream; `:9107` is scrapeable like the normal `:9106`).
- **Workloads left for inspection** (per root instruction to preserve state):
  `faults/pending-cpu` (Running, patched to 2 CPU by the real-agent action),
  `faults/scale-test` (2 replicas), `faults/rollback-test` (restored revision),
  `faults/auth-test` (1 replica); isolated executors `:18071` and `:18072` and
  the notification sink `:19096` remain running; applied RBAC objects
  (`edap-executor` SA/Role/RoleBinding + `edap-remediation-policy` ConfigMap)
  remain. `scripts/remediation/cleanup.ps1` removes the drill deployments
  (leaving `pending-cpu` unless `-IncludePendingCPU`); use `-StopExecutors`,
  `-DeleteKafkaTopics`, `-DropDatabases`, `-RemoveRBAC` for a full teardown.
  Evidence under `logs/remediation/` is not modified by cleanup.

## Follow-ups

1. Install/upgrade the chart in kind with `executor.backend=kubernetes`,
   `executor.rbac.create=true`, and a token/policy ConfigMap, then repeat the
   pending-cpu + deny + rollback drills from inside the cluster using the
   `edap-executor` ServiceAccount (drop the admin-kubeconfig dependency).
2. Run the `verify-fail` drill live (rollback to an unschedulable revision) and
   capture the `failed` + `rollback_needed=true` state in `/actions` and audit.
3. Wire `edap_executor_*` (including MTTR/rollback-rate/verification) into the
   Prometheus scrape config and a Grafana panel, and add a `PrometheusRule` for
   `policy_denied` spikes / verification failures.
4. Add an outbox/claim step so a Kubernetes write is never lost if the DB
   transaction fails after the API call, and consider shortening the row-lock
   window (approve -> approved commit, then execute/verify outside the lock).
5. README/roadmap/resume updates for P0-A (root's files).
