# Architecture (Day 2 state)

## Data flow

```
Alertmanager (in kind) ──webhook──> Go gateway (:18000)
                                        │  normalize alerts -> Event
                                        ▼
                                  Kafka raw_events  (key = fingerprint)
                                        │
                          Go aggregator (group "aggregator")
                          ├─ Redis idempotency / window markers
                          ├─ retries + backoff
                          ├─ DLQ on poison / exhausted retries
                          ▼
                                  Kafka incidents
                                        │
                                        ▼
                          Python LangGraph agent                  [Day 3+]
                            │        │          │
                            ▼        ▼          ▼
                      Prometheus   K8s tools   RAG (runbooks)
                            └────────┼──────────┘
                                     ▼
                              Kafka actions
                                     │
                                     ▼
                           Go executor (approval/audit)            [Day 5+]

Failure path: raw_events ──(invalid / retries exhausted)──> Kafka dead_letter
```

## Components

### Gateway (`cmd/gateway`, `internal/gateway`)

- `POST /webhook` accepts an Alertmanager v4 webhook payload; `GET /healthz`; metrics on `:9101`.
- Normalizes each firing alert into a `schemas/event.json` event:
  - `event_id` is a UUIDv5 over `(alert fingerprint, startsAt, status)`, so a notification retried by Alertmanager produces byte-identical events.
  - `fingerprint` is all alert labels sorted as `key=value;...` (stable across restarts and replicas).
  - `type` comes from the alert-name map (`KubePodPendingFault -> pod_pending`, ...); unknown alert names fall back to snake_case.
  - raw labels/annotations/timestamps are preserved under `payload`.
- Publishes with key = `fingerprint` so events for one alert/fingerprint stay ordered on one partition.
- If a produce fails, returns `503` so Alertmanager retries; resolved alerts are counted and acknowledged with 2xx.

### Aggregator (`cmd/aggregator`, `internal/aggregate`)

- Kafka consumer group `aggregator`; `CommitInterval: 0` and explicit `CommitMessages` after a record is settled.
- For each record:
  1. parse/validate the event (invalid -> DLQ immediately, `attempts=0`);
  2. check `processed:<event_id>` in Redis -> `duplicate`, done;
  3. for a windowed incident, check `window:<fingerprint>:<window_start>`:
     - not seen -> emit an incident, then write the window marker and processed marker, commit; `processed`
     - seen -> write processed marker, commit; `suppressed`
  4. on processing error: retry with exponential backoff up to `RETRY_MAX_ATTEMPTS`; then publish a `DeadLetter` envelope to `dead_letter` and commit only after that publish succeeds;
  5. if the DLQ publish itself fails, return an error; the consumer does not commit and retries the record.
- `AGGREGATION_WINDOW=0` disables step 3 (one incident per event); useful for the eval's aggregation-off arm.
- If the metrics listener fails to bind, the process reports the error and exits non-zero; it does not keep consuming silently without metrics.

### Lag exporter (`cmd/lag-exporter`, `internal/lag`)

A separate stateless process polls the `aggregator` group's lag through `kadm` and exposes `edap_consumer_lag{group,topic,partition}` on `:9103`. Keeping it out of the aggregator means the metric is still available in the failure mode it is meant to detect (the consumer being down or slow).

### Diagnosis agent and FastAPI (Day 3, live LLM pending)

- `python/src/edap/agent.py`: LangGraph graph `agent (LLM + MCP tools) -> tools -> agent -> finalize`. The finalize call produces a Pydantic `Diagnosis`; the loop stops on the evidence-complete message or the step budget.
- `python/src/edap/schemas.py`: `Diagnosis` (status, root cause, confidence, evidence, proposed actions, approval flag). A `diagnosed` result must cite evidence.
- `python/src/edap/api.py`: FastAPI `GET /healthz` and `POST /diagnose` (`{"incident": ...}`) on port 18066 by default; the agent is created lazily so a missing LLM key returns 503 with a clear reason.
- Guardrails: MCP tool allowlist, step budget, 20k-character tool-result truncation, forced approval on actions, schema validation. `AGENT_GUARDRAILS=false` is the future evaluation arm.
- `python/src/edap/consumer.py`: consumes `incidents` in group `agent` with manual commits, runs the agent, and produces a deterministic action (`action_id = uuid5("edap:action:" + incident_id)`, keyed by incident id) to `actions`; commits only after the action is produced, re-seeks and retries agent failures, logs and skips poison records. Contract: [schemas/action.json](../schemas/action.json).
- Verified by unit tests with a deterministic fake LLM ([docs/agent-progress.md](agent-progress.md)); the Kafka plumbing was smoke-tested against the real broker with a scripted agent. No live LLM result is claimed yet because no API key/model endpoint is configured. Next: executor for `actions` (Day 4) and live LLM verification.

### Tool service and MCP server (Day 3)

- `cmd/tool-service` / `internal/toolservice`: a Go gRPC service (`edap.tools.v1.ToolService`) providing instant PromQL queries, read-only Kubernetes describe/logs/events (pod, node, pvc, deployment, service) and a deterministic capacity calculator. Unary interceptors enforce API-key auth, a namespace allowlist, rate limiting and per-call timeouts, and emit one structured audit log line plus Prometheus metrics per call. No mutating Kubernetes RPCs exist.
- `python/src/edap/toolclient.py`: typed Python gRPC client.
- `python/src/edap/mcp_server.py`: FastMCP server exposing the five tools over Streamable HTTP (`/mcp`, default port 18065). The agent (Day 3, next) consumes these tools as an MCP client; RAG search is added to this server on Day 4.
- Verified 2026-12-18 against the live kind cluster and Prometheus ([docs/mcp-acceptance.md](mcp-acceptance.md)): real `Pending=4` query, pod describe with `Insufficient cpu`, pod logs, capacity calculation, auth and namespace denial.

### Redis key model (`internal/store`)

| Key | Written | Meaning |
|---|---|---|
| `edap:processed:<event_id>` | after the event is settled | redelivery is a no-op (TTL `IDEMPOTENCY_TTL`, default 24h) |
| `edap:window:<fingerprint>:<window_start_unix>` | after the incident is emitted | subsequent events of that fingerprint in the same window are suppressed (TTL window + 10m) |

Markers are written **after** the Kafka produce. A crash between produce and marker causes at-least-once redelivery, never loss. The incident ID is deterministic on `(fingerprint, window_start)`, so downstream can deduplicate the rare duplicate incident.

### Kafka topics

| Topic | Partitions | Key | Producer | Consumer |
|---|---|---|---|---|
| `raw_events` | 3 | fingerprint | gateway | aggregator |
| `incidents` | 3 | fingerprint | aggregator | agent (Day 3+) |
| `actions` | 3 | incident id (planned) | agent (Day 3+) | executor (Day 5+) |
| `dead_letter` | 1 | fingerprint (empty for unparseable records) | aggregator | operator / replay tool |

All topics are created by the one-shot `kafka-init` Compose service with replication factor 1 (single broker).

## Semantics and failure modes

| Scenario | Behaviour |
|---|---|
| Alertmanager retries the webhook (5xx) | Gateway answers 503 on produce failure; retried payload yields the same `event_id`; aggregator marks it duplicate |
| Kafka redelivers an already processed record | `processed:<event_id>` hit -> acknowledged as `duplicate`, no new incident |
| Same alert fires again in the same 5-minute window (different `startsAt`) | New `event_id`, same fingerprint/window -> suppressed, no new incident |
| Aggregator is stopped / restarted | Offsets are committed only after processing, so unprocessed records are redelivered and processed; lag grows while down and drains on restart |
| Processing fails transiently (Redis/Kafka blip) | Up to N attempts with exponential backoff; state is not written before success |
| Retries exhausted | `DeadLetter` with `attempts=N` and error; offset committed only after DLQ publish |
| Poison record (invalid JSON/schema) | Straight to DLQ with `attempts=0`; no retries, no incident |
| DLQ publish fails | Record not committed; consumer loops and retries, so nothing is dropped |
| Crash between incident produce and Redis markers | Redelivery emits the same incident again (same `incident_id`); downstream must upsert by `incident_id` |
| Incident emitted, then `MarkProcessed` keeps failing | Retry takes the window-seen path; if the marker still cannot be written, the record goes to `dead_letter` even though its incident exists (no loss; replay is suppressed by the window marker) |
| Alertmanager sends a malformed or >1 MiB notification | Gateway answers 4xx; Alertmanager does not retry 4xx and logs the failed notification. Monitor `edap_gateway_webhook_requests_total{result="bad_request"}` |
| Alert has no `startsAt` | Ignored (counted in `edap_gateway_alerts_ignored_total`); a wall-clock fallback would make the event ID nondeterministic across retries |
| Partition ordering | Events with the same fingerprint share a key and land on one partition |
| Aggregator replica count | One active consumer assumed; stop/restart was verified, horizontal scaling with rebalances is not |

## Observability

- Gateway (`:9101`): `edap_gateway_webhook_requests_total{result}`, `edap_gateway_events_produced_total{type}`, `edap_gateway_produce_errors_total{type}`, `edap_gateway_alerts_ignored_total`.
- Aggregator (`:9102`): `edap_aggregator_events_processed_total{outcome}`, `edap_aggregator_incidents_produced_total`, `edap_aggregator_retries_total`, `edap_aggregator_dead_letters_total`, `edap_aggregator_process_duration_seconds{outcome}`.
- Lag exporter (`:9103`): `edap_consumer_lag{group,topic,partition}`, `edap_aggregator_lag_poll_errors_total`.
- Prometheus in kind scrapes `host.docker.internal:9101`, `:9102` and `:9103` through `additionalScrapeConfigs` in the Helm values (optional; verify name resolution first).
- Grafana dashboards (Day 5): consumer lag, processing latency, agent steps, token usage.

## Decisions

- **kube-prometheus-stack in kind**: avoids a Compose Prometheus trying to scrape kube-state-metrics inside kind.
- **Kafka KRaft, one node**: minimal local setup; no ZooKeeper.
- **Dual Kafka listeners**: `localhost:29092` for host Go services, `kafka:9092` inside Compose.
- **Webhook port 18000**: 9000 can be inside a Windows Hyper-V excluded port range on the author's machine.
- **Redis host port 6380**: avoids colliding with other local stacks already using 6379.
- **kafka-go for consumer/producer, kadm for lag**: kafka-go gives manual offset commits with a small API; the lag query needs the Kafka admin protocol, which kadm provides.
- **Lag exporter as its own process**: lag must stay observable when the consumer is down; scraping it from the aggregator would make the alert blind in the most likely failure mode.
- **Deterministic event IDs, no wall-clock fallback**: alert events without `startsAt` are ignored instead of stamped with "now".
- **Go + Python split**: Go for event gateway/consumer/executor and reliability semantics; Python for the agent/RAG tooling in Day 3+.

## Real data rules

- Fault manifests create real Kubernetes failures; no canned prompts.
- `kube-state-metrics` metrics are the source for the alert rules.
- The webhook payload and the Prometheus alerts are the evidence the agent will use.
- Unit tests may use stubs; demo/eval must use the real cluster and a real LLM API.

## Next steps (expanded plan)

- **Day 3 (12/19, in progress):** kind + kube-prometheus-stack + real alert chain
  verified 2026-12-18 ([docs/kind-acceptance.md](kind-acceptance.md)); Go gRPC tool
  service + Python FastMCP client/server verified live
  ([docs/mcp-acceptance.md](mcp-acceptance.md)); next: Python agent (FastAPI +
  LangGraph) wiring the MCP tools, guardrails, RAG search, 5 scenarios.
- **Day 4:** RAG (Chroma, real documents, citations), 16 scenario definitions, 5xx service.
- **Day 5:** vLLM `/metrics` + TTFT; Go executor approval/audit with Postgres; Grafana 4 boards.
- **Day 6:** `capacity_plan`; Qdrant switchable with Chroma; all 8 fault classes.
- **Day 7:** 192-run evaluation + RAGAS subset + Kafka reliability tests and replay.
- **Day 8 (12/24):** README/demo/resume/interview material; core freeze.
- **Tier 2 (by 12/27):** OpenTelemetry + Tempo tracing, Makefile/CI, k6 load tests,
  platform self-observability/runbooks.
- **Tier 3 (committed, 12/28–29):** Helm chart + KEDA (scale the aggregator on Kafka
  lag) and Kafka runtime monitoring (kafka-exporter/JMX, broker and consumer-group
  metrics, Grafana panels, alert rules, runbook).
- **Tier 4 (unscheduled, documented):** Flink/Spark, Hadoop, Temporal, Schema Registry /
  Connect, Kafka EOS, ClickHouse, OPA, Streamlit console.
- **Verified 2026-12-18:** real kind faults -> Prometheus -> Alertmanager -> gateway ->
  incidents, plus live Grafana pipeline dashboard ([docs/kind-acceptance.md](kind-acceptance.md)).
  MCP server -> gRPC tool-service chain verified 2026-12-18
  ([docs/mcp-acceptance.md](mcp-acceptance.md)); LangGraph agent + FastAPI implemented
  and unit-tested with a fake LLM, and the Kafka consumer was smoke-tested with a
  scripted agent ([docs/agent-progress.md](agent-progress.md)); next: live LLM run,
  RAG search tool (Day 4) and executor for `actions`.

See [docs/roadmap.md](roadmap.md) for the public roadmap and acceptance criteria.
