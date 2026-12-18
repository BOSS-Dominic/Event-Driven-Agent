# Go action executor — approval state machine, Postgres audit, simulated execution

Status: implemented and verified 2026-12-18 (Day 5 core executor + Tier 2
Postgres store). The executor consumes the `actions` topic, enforces an approval
state machine, executes proposed actions **in simulation only**, and persists one
action row per `action_id` plus an append-only audit trail in Postgres 16.

Nothing in this component writes to Kubernetes or any external system: the
shipped `Executor` is `SimulatedExecutor`, and every result says explicitly that
no change was made.

## Components

| Path | Purpose |
|---|---|
| `cmd/executor/main.go` | Process wiring: config, Postgres connect + migrations, Kafka consumer (manual offset commits), HTTP API + metrics listeners, graceful shutdown. |
| `internal/executor/action.go` | `actions` contract (`schemas/action.json`) parsing/validation and the effective approval rule. |
| `internal/executor/state.go` | State constants, the transition table (`CanTransition`), approval sources. |
| `internal/executor/service.go` | The state machine: ingest policy, approve/reject, simulated execution, atomic state + audit writes, metrics updates. |
| `internal/executor/memory.go` | In-memory `Store` for unit tests (same transactional semantics as Postgres; not durable). |
| `internal/executor/postgres.go` | Postgres `Store` (`pgx/v5/pgxpool`), row locking, idempotent migration runner. |
| `internal/executor/processor.go` | Per-record Kafka handling: poison → DLQ, bounded retries/backoff, exhausted retries → DLQ, `model.DeadLetter` envelope. |
| `internal/executor/http.go` | HTTP API (health, actions, approve/reject, audit). |
| `internal/executor/simulate.go` | `SimulatedExecutor`: deterministic per-action no-op result. |
| `internal/executor/metrics.go` | Own Prometheus registry (`edap_executor_*`). |
| `internal/audit/audit.go` | Audit event vocabulary and record shape (`Event`, `Filter`). |
| `deploy/postgres/migrations/001_init.sql` | Canonical Postgres schema (idempotent). |
| `deploy/postgres/README.md` | Postgres/Compose/psql/integration-test instructions. |
| `deploy/compose.yml` | Added `postgres` (host port 5433, named volume, healthcheck) and `executor` services; existing services untouched. |
| `internal/executor/testdata/` | Contract fixtures: pod_pending, no-approval, reject candidate, and the **live** action message captured from the real agent run (`action_live_pvc_pending.json`). |

Dependency change outside the listed write scopes: `go.mod`/`go.sum` gained
`github.com/jackc/pgx/v5 v5.13.0` (and its transitive `pgpassfile`,
`pgservicefile`, `puddle/v2`, `golang.org/x/sync`). No other Go package was
modified.

## Action contract (consumes `python/src/edap/consumer.py` output)

`schemas/action.json` is the contract. The executor validates the fields the
state machine relies on and ignores unknown fields (the live Python `Diagnosis`
also carries `severity` and `suggestion`, which are preserved in the stored
message):

- `schema_version == "1.0"`, `status == "proposed"`;
- `action_id`, `incident_id` non-empty (≤ 200 chars);
- `requires_approval` present (top level);
- `created_at` present and RFC3339;
- `diagnosis` with `status` ∈ {`diagnosed`, `insufficient_evidence`},
  non-empty `root_cause`, `confidence` ∈ [0,1], `evidence` array (items need
  non-empty `source`/`detail`), `actions` array (items need non-empty
  `action`), and `requires_approval`;
- `agent` with `model`, `prompt_version`, `steps` ≥ 0, `tool_calls` ≥ 0 and
  `tools` array.

Empty `evidence`/`actions`/`tools` arrays are accepted; missing arrays are not.
Invalid JSON or a contract violation is a poison record: dead-lettered with
`attempts=0` (never retried, never silently dropped). `testdata/action_live_pvc_pending.json`
is the exact message produced by the live DeepSeek+RAG agent on 2026-12-18 and
is used as a compatibility regression test.

**Effective approval rule:** an action requires approval if *any*
`requires_approval` flag in the message is true — top-level, `diagnosis`, or any
individual proposed action. The Python producer sets the top-level flag from the
diagnosis; checking all flags means a future producer cannot bypass approval by
disagreeing with itself.

## State machine and policy

```
manual (requires_approval=true, EXECUTOR_AUTO_APPROVE=false):
    proposed -> pending_approval -> approved -> executed
                                  \-> failed
                     \-> rejected

automated (requires_approval=false, or EXECUTOR_AUTO_APPROVE=true):
    proposed -> approved -> executed (or failed)
```

| Effective `requires_approval` | `EXECUTOR_AUTO_APPROVE` | Ingest behaviour | `approval_source` |
|---|---|---|---|
| true | false (default) | `proposed -> pending_approval`; waits for `POST /approve` or `/reject` | — |
| false | false (default) | `proposed -> approved -> executed` without a human (the contract says no approval is needed) | `policy` |
| any | true | `proposed -> approved -> executed` for **every** action (automated-evaluation mode) | `auto` |

`EXECUTOR_AUTO_APPROVE` is the documented hook for the 192-run evaluation
harness: it simulates approval and execution for all actions so duplicate action
rate can be measured from `edap_executor_duplicates_total` / the audit trail.
The default stays manual. Invalid boolean values fail startup rather than
silently changing policy.

- `approved` is an **in-flight** state: the approval and the simulated execution
  commit in the same transaction, so a committed row is normally already
  `executed` or `failed`. A row observed in `approved` can be completed at most
  once by a repeated approve (recovery path, covered by tests).
- `rejected`, `executed`, `failed` are terminal.
- Approving an already `executed` action returns `outcome=already_executed`,
  `idempotent=true` and changes nothing. Approving `failed` returns
  `already_failed` and does **not** retry execution. Approving a `rejected`
  action (or rejecting an `executed`/`approved`/`failed` one) is HTTP 409.
- Rejecting an already rejected action returns `already_rejected`,
  `idempotent=true` and changes nothing.
- A repeated reject of a rejected action or repeated approve of an executed
  action writes no new state transition or audit row; the original
  approver/decision/timestamps are preserved.

### Idempotency and duplicate delivery

- `executor_actions.action_id` is the PRIMARY KEY. Ingest is
  `INSERT ... ON CONFLICT (action_id) DO NOTHING`; a duplicate delivery changes
  no state, executes nothing, increments `edap_executor_duplicates_total`, logs
  `duplicate action delivery ignored`, and appends one `duplicate_delivery` audit
  row (with the Kafka topic/partition/offset and the action's current state).
- Approve/reject read the row with `SELECT ... FOR UPDATE` and run the simulated
  execution under that lock, so concurrent approve calls execute a given action
  at most once (verified with 8 concurrent Postgres approvals and 10 concurrent
  in-memory approvals).
- The Kafka offset is committed only after `Handle` returned nil, i.e. after the
  transaction that persisted the action (or the duplicate audit row, or the DLQ
  publish) committed. A crash before the commit results in redelivery; the
  `action_id` uniqueness makes the redelivery a no-op.

### Failure semantics (Kafka)

Mirrors the aggregator, with the shared `model.DeadLetter` envelope
(`dead_letter` topic by default; override with `DLQ_TOPIC`):

| Situation | Behaviour |
|---|---|
| Invalid JSON / contract violation | Dead-lettered immediately with `attempts=0`; offset committed only after the DLQ publish succeeds. Valid JSON is embedded as `payload`, invalid bytes as `raw_payload`. |
| Transient ingest error (e.g. Postgres blip) | Up to `RETRY_MAX_ATTEMPTS` attempts with exponential backoff (`RETRY_BASE_BACKOFF`, doubling). |
| Retries exhausted | Dead-lettered with `attempts=RETRY_MAX_ATTEMPTS`, key = `incident_id`, error = last failure; offset committed only after the DLQ publish succeeds. |
| DLQ publish fails | `Handle` returns an error; the consumer does not commit and retries the same record after `RETRY_DELAY`. Nothing is dropped. |
| Cancellation during backoff/ingest | Returns `context.Canceled`; nothing is dead-lettered and the offset is not committed. |
| Duplicate `action_id` | Not an error: durable duplicate handling succeeds, offset is committed. |
| Kafka commit fails | Commit is retried without re-fetching/re-handling the record. |

Targeted DLQ topic: the executor writes to `DLQ_TOPIC` (default `dead_letter`,
the same 1-partition topic the aggregator uses). The live tests used a dedicated
`dead_letter_acceptance` topic so they did not pollute the shared DLQ.

### Simulated execution

`SimulatedExecutor.Execute` returns one `SimulatedStep` per `diagnosis.actions`
item with a deterministic description such as
`simulated: would apply "update nodeSelector" to deployment/faults/pending-selector; no change was made`
and a summary stating `simulated N proposed action(s) for incident ...; no
Kubernetes or external change was made`. If `diagnosis.actions` is empty the
action is still moved to `executed` with zero steps (a no-op execution).
An injected executor error marks the action `failed` with `failure_reason` and
`execution = null`; context cancellation aborts and rolls back instead.

## HTTP API

Default `HTTP_ADDR=:18070`. Responses are JSON; errors are
`{"error":"not_found|conflict|bad_request|internal_error","message":"..."}`.
Limits: actions default 50 / max 200; audit default 100 / max 500 (larger
values are clamped; non-integers or values < 1 are 400). Listing order is
newest-first (`created_at DESC, action_id ASC` for actions; `id DESC` for
audit).

| Method + path | Behaviour |
|---|---|
| `GET /healthz` | `200 {"status":"ok","database":"ok","auto_approve":false}`; `503 {"status":"degraded","database":"unavailable",...}` if Postgres ping fails (the internal error is logged, not returned). |
| `GET /actions?state=&limit=` | `{"actions":[...],"count":n,"limit":l}`. `state` optional, must be a valid state. |
| `GET /actions/{id}` | The action record (fields below), or `404`. |
| `POST /actions/{id}/approve` | Body optional: `{"approver":"alice","note":"..."}` (unknown fields ignored, empty body → `approver=api`). Returns `{"action":{...},"outcome":"executed|failed|already_executed|already_failed","idempotent":bool}`. `404` unknown, `409` if rejected/proposed. |
| `POST /actions/{id}/reject` | Body optional: `{"approver":"bob","reason":"..."}` (`note` is accepted as an alias). Returns `{"action":{...},"outcome":"rejected|already_rejected","idempotent":bool}`. `404` unknown, `409` unless the action is `pending_approval`/`rejected`. |
| `GET /audit?limit=&action_id=&event=` | `{"events":[...],"count":n,"limit":l}` newest-first. `action_id` and `event` filters optional; `event` must be one of the known audit events. |

An action record contains: `action_id`, `incident_id`, `incident_type`,
`fingerprint`, `state`, `requires_approval` (effective), `auto_approved`,
`approval_source` (`api|policy|auto`), `decided_by`, `decision_note`,
`reject_reason`, `failure_reason`, `proposed_actions`, `execution` (simulated
result, absent until executed), `message` (original action message), `source`
(Kafka topic/partition/offset), `created_at`, `updated_at`, and
`approved_at`/`rejected_at`/`executed_at`/`failed_at` (null until reached).
`proposed_actions` is re-derived from the stored message; the JSONB round-trip
normalises whitespace/key order, so the stored `message` is semantically (not
byte-for-byte) identical to the consumed JSON.

### Examples

```bash
# pending state after consuming a requires_approval=true action
curl -sS http://127.0.0.1:18070/actions
curl -sS http://127.0.0.1:18070/actions/5a372e58-cacc-516a-8aa6-f5a2e6c708cb

# approve (simulated execution) and reject
curl -sS -X POST http://127.0.0.1:18070/actions/<id>/approve \
  -H 'Content-Type: application/json' \
  -d '{"approver":"alice","note":"looks right"}'
curl -sS -X POST http://127.0.0.1:18070/actions/<id>/reject \
  -H 'Content-Type: application/json' \
  -d '{"approver":"bob","reason":"needs a change window"}'

# audit trail (newest first) and per-action filter
curl -sS 'http://127.0.0.1:18070/audit?limit=20'
curl -sS 'http://127.0.0.1:18070/audit?action_id=<id>'
```

Example approve response (trimmed):

```json
{
  "action": {
    "action_id": "5a372e58-cacc-516a-8aa6-f5a2e6c708cb",
    "state": "executed",
    "requires_approval": true,
    "auto_approved": false,
    "approval_source": "api",
    "decided_by": "acceptance-operator",
    "approved_at": "2026-12-18T14:52:27.36874Z",
    "executed_at": "2026-12-18T14:52:27.370677Z",
    "execution": {
      "simulated": true,
      "summary": "simulated 2 proposed action(s) for incident 60c508bc-2810-5c40-80b4-59b2ff413352; no Kubernetes or external change was made",
      "actions": [
        {"index": 0, "action": "Update PVC ...", "result": "simulated: would apply ...; no change was made"}
      ]
    }
  },
  "outcome": "executed",
  "idempotent": false
}
```

### Auth / local assumptions

**There is no authentication or authorization.** The API is for local operation
(host or the Compose network) only and must not be exposed publicly. It binds
`HTTP_ADDR` (`:18070`); run it behind a firewall/private network if that matters.
The Kafka consumer and Postgres are also unauthenticated local dev services.
The Compose Postgres credentials (`edap`/`edap`) are dev-only; override
`POSTGRES_DSN` for any shared deployment. No `.env` values are read by the Go
executor.

## Postgres schema and migrations

Canonical schema: `deploy/postgres/migrations/001_init.sql`. Two tables:

- `executor_actions` — one row per `action_id` (PRIMARY KEY, the uniqueness
  guarantee). State `CHECK` constraint, effective approval flag, decision and
  execution timestamps, original message (`payload JSONB`), simulated result
  (`execution JSONB`), Kafka source.
- `executor_audit` — append-only trail: `id BIGSERIAL`, `action_id` FK →
  `executor_actions` (`ON DELETE CASCADE`), `event`, `actor`, `from_state`,
  `to_state`, `detail JSONB`, `created_at`. Transition events use the target
  state name (`proposed`, `pending_approval`, `approved`, `rejected`,
  `executed`, `failed`); `duplicate_delivery` is the only non-transition event.

Migrations are idempotent (`CREATE TABLE/INDEX IF NOT EXISTS`). The executor
applies every `*.sql` file in `EXECUTOR_MIGRATIONS_DIR` at startup (name order,
one transaction per file under `pg_advisory_xact_lock`). Compose also mounts the
directory into Postgres `/docker-entrypoint-initdb.d` so a fresh volume has the
tables immediately. Postgres stores timestamps at microsecond precision (the
approve response echoes the in-memory nanosecond value; subsequent reads show the
stored microsecond value).

See [deploy/postgres/README.md](../deploy/postgres/README.md) for psql commands,
reset instructions and the integration-test database setup.

## Metrics (`METRICS_ADDR`, default `:9106`)

Own Prometheus registry; all series are pre-created at zero so dashboards see
the families before the first action.

| Metric | Labels | Meaning |
|---|---|---|
| `edap_executor_actions_total` | `state` | State transitions entered (`proposed`, `pending_approval`, `approved`, `rejected`, `executed`, `failed`). |
| `edap_executor_actions_current` | `state` | Current rows per state. Rehydrated from Postgres at startup (`RefreshGauges`), then maintained from committed transitions. |
| `edap_executor_duplicates_total` | — | Redelivered `action_id`s deduplicated; no state change or second execution. |
| `edap_executor_approvals_total` | `decision`, `source` | Approval decisions recorded: `decision` ∈ {`approved`,`rejected`}, `source` ∈ {`api`,`policy`,`auto`}. |
| `edap_executor_executions_total` | `result` | Simulated execution attempts: `executed` / `failed`. |
| `edap_executor_dead_letters_total` | — | Records written to the DLQ (poison or retries exhausted). |
| `edap_executor_retries_total` | — | Ingest retries after transient failures. |

Counters are per-process and reset when the executor restarts (standard
Prometheus counter semantics); `edap_executor_actions_current` is the
restart-safe view and is reloaded from Postgres at startup. The executor metrics
are not yet added to the Helm scrape config or Grafana boards (those files are
outside this task's write scope): scrape `host.docker.internal:9106` or
`host.docker.internal:9106/metrics` from Prometheus as a follow-up.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `localhost:29092` | Comma-separated brokers (Compose sets `kafka:9092`). |
| `ACTIONS_TOPIC` | `actions` | Input topic. |
| `GROUP_ID` | `executor` | Consumer group; manual commits. |
| `DLQ_TOPIC` | `dead_letter` | Dead-letter topic (shared `model.DeadLetter` envelope). |
| `POSTGRES_DSN` | `postgres://edap:edap@localhost:5433/edap?sslmode=disable` | Postgres connection string. Compose uses `postgres://edap:edap@postgres:5432/edap?sslmode=disable`. Never logged; malformed-DSN errors are generic so credentials cannot leak. |
| `EXECUTOR_MIGRATIONS_DIR` | `deploy/postgres/migrations` | Directory of idempotent `*.sql` migrations applied at startup; Compose mounts it at `/migrations`. |
| `HTTP_ADDR` | `:18070` | Approval/read API listener. |
| `METRICS_ADDR` | `:9106` | Prometheus listener. |
| `EXECUTOR_AUTO_APPROVE` | `false` | Automated-evaluation mode: `true` approves and simulates **every** action at ingest (see policy table). Invalid values fail startup. |
| `RETRY_MAX_ATTEMPTS` | `3` | Ingest attempts per record before dead-lettering. |
| `RETRY_BASE_BACKOFF` | `200ms` | First retry delay; doubles per attempt. |
| `RETRY_DELAY` | `1s` | Consumer-loop delay before retrying an unsettled record, a failed fetch or a failed commit. |

Both listeners are bound synchronously before consuming: if `HTTP_ADDR` or
`METRICS_ADDR` cannot bind (or Postgres/migrations fail), the process exits
non-zero without parking actions. `SIGINT`/`SIGTERM` triggers graceful shutdown
(stop consuming after the current record, wait for the loop, shut down both HTTP
servers with a 10s budget).

## Running

```bash
# Host binary against Compose Kafka + Postgres (repo root; Go 1.27)
export KAFKA_BOOTSTRAP=localhost:29092
export POSTGRES_DSN='postgres://edap:edap@localhost:5433/edap?sslmode=disable'
go run ./cmd/executor            # or: go build -o bin/executor.exe ./cmd/executor && ./bin/executor.exe
curl -sS http://127.0.0.1:18070/healthz

# Compose (Postgres + executor; Kafka/Redis/gateway/aggregator keep running)
docker compose -f deploy/compose.yml up -d postgres executor
curl -sS http://127.0.0.1:18070/healthz
curl -sS http://127.0.0.1:9106/metrics | grep '^edap_executor_'
```

Automated evaluation mode (only for the harness; default remains manual):

```bash
EXECUTOR_AUTO_APPROVE=true go run ./cmd/executor
# or add EXECUTOR_AUTO_APPROVE: "true" to the executor service in Compose
```

Tests:

```bash
go test ./...                                        # all packages; Postgres tests skip without the env var
docker compose -f deploy/compose.yml exec postgres createdb -U edap edap_executor_test
EXECUTOR_TEST_POSTGRES_DSN='postgres://edap:edap@localhost:5433/edap_executor_test?sslmode=disable' \
  go test ./internal/executor -run TestPostgres -v   # real Postgres 16 integration tests
gofmt -l cmd/executor internal/executor internal/audit
go vet ./...
```

`internal/executor/postgres_test.go` refuses to run against a database whose
name does not contain `test` because it truncates the executor tables.

## Verification evidence (2026-12-18)

Environment: Windows, Go 1.27.5, Docker Desktop; Compose Kafka (`edap-kafka`,
KRaft) + Redis + gateway + aggregator + lag-exporter + new `postgres:16-alpine`
(`edap-postgres`, host `5433`, healthy); `actions` topic contained the real live
action from the DeepSeek+RAG Python consumer;
`edap` database initialised from `deploy/postgres/migrations/001_init.sql`.
Fixture actions used for the test-topic runs are the JSON files in
`internal/executor/testdata/`; the real-action run used the actual message on
the `actions` topic.

### 1. Static checks and tests

```text
gofmt -l cmd/executor internal/executor internal/audit   -> (no output)
go vet ./...                                             -> exit 0
go build ./...                                           -> exit 0
go build -trimpath -o bin/executor.exe ./cmd/executor    -> bin/executor.exe 21.62 MB
go test ./...                                            -> all packages ok (aggregator, audit, executor,
                                                            faulthttp, gateway, model, store, toolservice, ...)
go test -v ./internal/audit/... ./internal/executor/... ./cmd/executor/...
                                                         -> 80 top-level tests PASS, 0 FAIL, 0 SKIP
                                                            (2 audit, 71 executor incl. 11 Postgres, 7 cmd/executor)
```

`EXECUTOR_TEST_POSTGRES_DSN` pointed at `edap_executor_test` on the Compose
Postgres. The 11 Postgres tests cover: idempotent migrations + PK/FK/CHECK
constraints, full lifecycle, auto-approve mode, failed-execution persistence,
**8 concurrent approvals → exactly one execution**, transaction rollback, audit
FK integrity, duplicate insert uniqueness, list ordering/limits/tie-break, and
a round-trip of the real live action (`TestPostgresLiveActionRoundTrip`).

### 2. Real live action through the executor (host binary + Compose Postgres + Compose Kafka)

Real message: `action_id=5a372e58-cacc-516a-8aa6-f5a2e6c708cb`,
`incident_id=60c508bc-2810-5c40-80b4-59b2ff413352`, `pvc_pending`, produced by
the live Python consumer (DeepSeek + RAG; `agent.model=deepseek-chat`,
`prompt_version=2026-12-18.2`, 4 steps, 7 tool calls, 7 evidence items,
2 proposed actions, `requires_approval=true`).

Exact commands (repo root; env as in "Running"; `GROUP_ID=executor`,
`ACTIONS_TOPIC=actions`, `POSTGRES_DSN=.../edap`):

```text
bin\executor.exe                                     # consumed actions[2]@0
GET /actions -> 5a372e58-... state=pending_approval  source={topic:actions, partition:2, offset:0}
GET /audit?action_id=5a372e58-... -> proposed(id 1), pending_approval(id 2)
POST /actions/5a372e58-.../approve {"approver":"acceptance-operator",
     "note":"simulated approval for executor acceptance; no real changes"}
  -> HTTP 200 {"outcome":"executed","idempotent":false,"action":{"state":"executed",...}}
GET /audit?action_id=5a372e58-... -> executed(id 4), approved(id 3), pending_approval(id 2), proposed(id 1)
GET /metrics: edap_executor_actions_total{state="proposed"} 1
              edap_executor_actions_total{state="pending_approval"} 1
              edap_executor_actions_total{state="approved"} 1
              edap_executor_actions_total{state="executed"} 1
              edap_executor_approvals_total{decision="approved",source="api"} 1
              edap_executor_executions_total{result="executed"} 1
              edap_executor_duplicates_total 0
```

Captured details: `requires_approval=true`, `auto_approved=false`,
`approval_source=api`, `decided_by=acceptance-operator`,
`approved_at=2026-12-18T14:52:27.36874Z`,
`executed_at=2026-12-18T14:52:27.370677Z`, execution summary
`simulated 2 proposed action(s) for incident 60c508bc-2810-5c40-80b4-59b2ff413352; no Kubernetes or external change was made`
with 2 simulated steps. The full pending/approved/audit JSON is in
`logs/acceptance-real-evidence.txt` (gitignored).

**Duplicate redelivery of the real action:** the executor was stopped, the
`executor` group was reset offline to earliest on `actions`
(`kafka-consumer-groups.sh --group executor --topic actions --reset-offsets
--to-earliest --execute`, which reported `actions 2 -> 0`), and the binary was
restarted:

```text
log: "duplicate action delivery ignored" action_id=5a372e58-... state=executed
     topic=actions partition=2 offset=0
GET /actions/5a372e58-... -> state=executed, executed_at=2026-12-18T14:52:27.370677Z (unchanged)
GET /audit?action_id=5a372e58-... -> 5 events: duplicate_delivery(id 5,
     detail {group:executor, offset:0, partition:2, state:executed, topic:actions}),
     executed(id 4), approved(id 3), pending_approval(id 2), proposed(id 1)
GET /metrics (fresh process): edap_executor_duplicates_total 1;
     edap_executor_executions_total{result="executed"} 0; edap_executor_actions_total all 0
Postgres: 1 row in executor_actions; audit events approved=1, duplicate_delivery=1,
     executed=1, pending_approval=1, proposed=1
```

So the redelivered real action did **not** execute a second time: one
`executed` audit row, one row per `action_id`, `executed_at` unchanged (the
fresh process reports zero counters because counters are per-process; the
durable proof is the DB row and audit trail). Evidence:
`logs/acceptance-real-redelivery2.txt`.

### 3. Mechanical test-topic runs (fixtures, real Kafka + real Postgres)

These are clearly fixture-driven runs on dedicated topics/DBs, used to cover the
paths the single live action does not: reject, duplicate-while-pending,
schema-invalid poison, `requires_approval=false` policy, and auto-approve mode.

Setup: topics `actions_acceptance`, `actions_acceptance_auto`,
`dead_letter_acceptance`; databases `edap_acceptance` (fixtures) and
`edap_executor_test` (Postgres tests); host binary with `HTTP_ADDR=:18071`,
`METRICS_ADDR=:9107`; fixtures produced with a real `aiokafka` producer
(`logs/produce_actions.py`, gitignored).

**Manual mode (`EXECUTOR_AUTO_APPROVE=false`, group `executor_acceptance`,
`actions_acceptance`):**

```text
actions_acceptance offsets: 0 reject_candidate, 1 reject_candidate (duplicate), 2 poison (invalid JSON)
log: action recorded awaiting approval ... offset 0
     duplicate action delivery ignored ... state pending_approval offset 1
     invalid action message, dead-lettering ... offset 2
     record moved to dead_letter ... attempts 0
GET /actions -> 7bcf8e22-... state=pending_approval (one row only)
GET /audit?action_id=7bcf8e22-... -> duplicate_delivery(id 3, offset 1), pending_approval(2), proposed(1)
DLQ dead_letter_acceptance -> model.DeadLetter: source_topic=actions_acceptance,
     partition=0, offset=2, consumer_group=executor_acceptance, attempts=0,
     error="decode action message: ...", raw_payload="{schema_version:1.0,...}"
metrics: actions_current{pending_approval}=1, actions_total{proposed}=1,
     pending_approval=1, duplicates_total=1, dead_letters_total=1
POST reject {"approver":"acceptance-operator","reason":"reject path acceptance check"}
  -> HTTP 200 {"outcome":"rejected","idempotent":false,"action":{"state":"rejected",...}}
POST reject again -> HTTP 200 {"outcome":"already_rejected","idempotent":true}
POST approve after reject -> HTTP 409 {"error":"conflict","message":"action state conflict: ... was rejected and cannot be approved"}
audit -> rejected(8, actor acceptance-operator, detail {reason, source:api}), pending_approval(7), proposed(6)
```

A second reject-candidate fixture (`e39d95e4-df98-50df-9b9a-1b8144bc3f0d`,
`logs/action_reject_live.json`) was used for the reject-path evidence; an
earlier fixture `7bcf8e22-...` was pending and approved during the same run
(its reject request was malformed by a shell-quoting mistake, so the approve
path executed it: `outcome=executed`, `executed_at=2026-12-18T14:50:14.375269Z`),
which incidentally also confirms the pending → approve → executed path on a
second action. Evidence: `logs/acceptance-manual-evidence.txt` and
`logs/acceptance-manual-reject.txt`.

**Auto-approve mode (`EXECUTOR_AUTO_APPROVE=true`, group
`executor_acceptance_auto`, `actions_acceptance_auto`):**

```text
offsets: 0 pod_pending (requires_approval=true), 1 duplicate, 2 no_approval, 3 poison
log: action auto-approved and simulated (pod_pending) / duplicate ignored / action auto-approved and simulated (no_approval) / poison DLQ
GET /actions -> 937a9058-... executed auto_approved=true approval_source=auto decided_by=auto-approve (2 steps)
                72abe9d1-... executed auto_approved=true approval_source=auto decided_by=auto-approve (1 step)
GET /audit?action_id=937a9058-... -> duplicate_delivery(12, offset 1, state executed), executed(11), approved(10, actor auto-approve, detail {source:auto, note:EXECUTOR_AUTO_APPROVE=true}), proposed(9)
POST approve on executed -> HTTP 200 {"outcome":"already_executed","idempotent":true}
POST reject on executed  -> HTTP 409 conflict
metrics: approvals_total{decision="approved",source="auto"} 2,
         executions_total{result="executed"} 2, duplicates_total 1, dead_letters_total 1
Postgres edap_acceptance: pod_pending auto_approved=t executed; no_approval auto_approved=t executed;
         reject_candidate rejected; 7bcf8e22 executed (from manual run)
DLQ: both poison envelopes (offsets 2 and 3, attempts 0, raw_payload)
```

Evidence: `logs/acceptance-auto-evidence.txt`, `logs/acceptance-auto.log`.

### 4. Compose

- `docker compose -f deploy/compose.yml config --quiet` → exit 0 (new `postgres`
  and `executor` services, volume, mounts, depends_on validated).
- `docker compose -f deploy/compose.yml up -d postgres` → `edap-postgres`
  `Up ... (healthy)`, host port 5433, fresh volume initialised from
  `deploy/postgres/migrations/001_init.sql` (`executor_actions`,
  `executor_audit` present).
- Existing services remained up and healthy: kafka, redis, gateway, aggregator,
  lag-exporter (unchanged definitions).
- **Not completed:** the `executor` image build via
  `docker compose -f deploy/compose.yml up -d --build executor` did not finish
  in this working block. The build was started from the same `deploy/Dockerfile`
  with `SERVICE=executor`; it rebuilt the `go mod download` layer after `go.mod`
  gained pgx and made no cache progress for ~25 minutes (likely a slow/blocked
  module download inside the build container under the current network/load),
  so it was cancelled. The Compose **executor** service definition is validated
  by `compose config`, and the executor binary itself builds and was exercised
  end-to-end against the Compose Postgres and Compose Kafka as a host process
  (sections 2 and 3 above, the task's allowed "host binary + Compose postgres"
  path). Completing `docker compose -f deploy/compose.yml up -d --build executor`
  once the Docker build network is healthy is the one remaining Compose check;
  the executor container expects the migrations mount at `/migrations`
  (set in `deploy/compose.yml`) and reads `POSTGRES_DSN` from the Compose
  environment.

## Limitations and non-goals

- **Simulated execution only.** No Kubernetes API call exists in this component;
  the `Executor` interface is the extension point, and a real executor would
  need its own side-effect idempotency/outbox design (and should not run inside
  the database transaction). `approving/executing twice executes once` holds for
  the simulated executor via the row lock + transaction.
- **No authentication.** Local/trusted-network only; see "Auth / local
  assumptions". Any caller who can reach `:18070` can approve/reject.
- **Single-instance assumptions.** The consumer group serializes partition
  ownership; concurrent decisions are safe through Postgres row locks, but the
  `edap_executor_actions_current` gauge and per-process counters are maintained
  by each process (`RefreshGauges` rehydrates the gauge at startup); no
  multi-replica gauge aggregation was tested.
- **`failed` is terminal.** A failed execution is not retried by a repeated
  approve; retrying a failed action would need an explicit new operation. With
  `SimulatedExecutor` production failures only come from cancellation (which
  rolls back rather than marking failed).
- **No action expiry / approval timeout.** Pending actions wait indefinitely for
  a human decision; a sweep/timeout is a follow-up (Temporal is the Tier 4
  candidate for human-approval workflows).
- **`action_id` is trusted as the identity.** The executor does not recompute
  it from `incident_id`; the Python producer's deterministic UUIDv5 is the
  contract. A producer that reuses an `action_id` for different content would be
  deduplicated as the same action.
- **DLQ replay is manual.** `dead_letter` (or a dedicated DLQ topic) records
  poison/exhausted actions with the original payload; there is no replay tool
  in this scope (the general DLQ replay tool is a Day 7 roadmap item).
- **No Grafana board or scrape config change.** Executor metrics are exposed on
  `:9106`; adding them to `deploy/helm`/`deploy/grafana` was outside the write
  scopes for this task (Tier 2/3 follow-up).
- **JSONB normalisation.** Stored `message`/`detail` JSON is normalised by
  Postgres; numbers in audit `detail` come back as JSON numbers (float64 in Go),
  and timestamps come back at microsecond precision. The API remains
  semantically identical.
- **Sandbox/verification environment notes.** The Windows `C:` drive was nearly
  full, so the Go build cache/temp/module cache were pointed at the gitignored
  `.edap/` directory on `I:` for local runs; this does not affect the repo.
  `logs/`, `.edap/` and `bin/` are gitignored; the acceptance evidence under
  `logs/` is not committed. The real action remains on the `actions` topic
  (never deleted); the `edap` database holds its `executed` state plus audit
  trail. Test resources left for inspection: topics `actions_acceptance`,
  `actions_acceptance_auto`, `dead_letter_acceptance`; databases
  `edap_acceptance`, `edap_executor_test`. Drop/truncate them when no longer
  needed; the Compose `edap` database is separate.

## Follow-ups

1. Finish `docker compose -f deploy/compose.yml up -d --build executor` and
   confirm the container consumes a test action on a test topic (or the
   redelivered real action) and passes `/healthz` — same expectations as the
   host binary evidence above.
2. Add `host.docker.internal:9106` to the Prometheus scrape config and an
   "Actions / approvals" panel/row to the Grafana boards.
3. Wire the 192-run evaluation to read `edap_executor_duplicates_total` and the
   `executor_actions`/`executor_audit` tables for the duplicate-action-rate
   metric; run the harness with `EXECUTOR_AUTO_APPROVE=true`.
4. Optional: approval timeout/expiry, DLQ replay tool, and a real-executor
   outbox/claim design if write actions ever become in scope (they are
   explicitly out of scope for this project).
