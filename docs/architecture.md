# Architecture (updated 2026-12-19)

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

### Diagnosis agent and FastAPI (Day 3–4, live-verified)

- `python/src/edap/agent.py`: LangGraph graph `agent (LLM + MCP tools) -> tools -> agent -> finalize`. The finalize call produces a Pydantic `Diagnosis`; the loop stops on the evidence-complete message or the step budget. Prompt version `2026-12-18.2`.
- `python/src/edap/schemas.py`: `Diagnosis` (status, root cause, confidence, severity, evidence, suggestion, proposed actions, approval flag). A `diagnosed` result must cite evidence. Evidence sources are tool observations or runbook `file#section` citations.
- `python/src/edap/api.py`: FastAPI `GET /healthz` and `POST /diagnose` (`{"incident": ...}`) on port 18066 by default; the agent is created lazily so a missing LLM key returns 503 with a clear reason.
- Guardrails: MCP tool allowlist, step budget, 20k-character tool-result truncation, forced approval on actions, schema validation, optional RAG-off switch (`AGENT_RAG_ENABLED=false`); `AGENT_GUARDRAILS=false` remains available for a guardrail-off check.
- `python/src/edap/consumer.py`: consumes `incidents` in group `agent` with manual commits, runs the agent, and produces a deterministic action (`action_id = uuid5("edap:action:" + incident_id)`, keyed by incident id) to `actions`; commits only after the action is produced, re-seeks and retries agent failures, logs and skips poison records. Contract: [schemas/action.json](../schemas/action.json).
- Live-verified 2026-12-18 with DeepSeek `deepseek-chat` on real kind incidents, with and without RAG; the live consumer produced a real action for a `pvc_pending` incident. Details: [docs/agent-progress.md](agent-progress.md).

### Tool service and MCP server (Day 3–4)

- `cmd/tool-service` / `internal/toolservice`: a Go gRPC service (`edap.tools.v1.ToolService`) providing instant PromQL queries, read-only Kubernetes describe/logs/events (pod, node, pvc, deployment, service) and a deterministic capacity calculator. Unary interceptors enforce API-key auth, a namespace allowlist, rate limiting and per-call timeouts, and emit one structured audit log line plus Prometheus metrics per call. No mutating Kubernetes RPCs exist.
- `python/src/edap/toolclient.py`: typed Python gRPC client.
- `python/src/edap/mcp_server.py`: FastMCP server exposing six tools over Streamable HTTP (`/mcp`, default port 18065): `query_metrics`, `k8s_describe`, `k8s_logs`, `k8s_events`, `search_runbook`, `calculate_capacity`.
- Verified 2026-12-18 against the live kind cluster and Prometheus ([docs/mcp-acceptance.md](mcp-acceptance.md)): real `Pending=4` query, pod describe with `Insufficient cpu`, pod logs, capacity calculation, auth and namespace denial.

### Runbook RAG (Day 4)

- Corpus: runbooks under `runbooks/` (including operations/SLO/paging), real benchmark reports under `reports/vllm/`, and `docs/architecture.md`; current **291 chunks / 22 sources** (growth: 121 → 214 → 217 → 287 → 291; RAGAS/top-k/hybrid measured on the 217 snapshot).
- `python/src/edap/rag/`: Markdown heading chunking (800/120, ignoring headings in code fences), ONNX all-MiniLM-L6-v2 embeddings, persistent Chroma store, ingest CLI, and `search_runbook` service.
- `search_runbook(query, top_k, category)` returns chunks with `source`, `section`, `score` and `file#section` citations. Live DeepSeek run cited `runbooks/kubernetes/pod-pending.md#Variant B: nodeSelector / taint mismatch`. Details: [docs/rag.md](rag.md).

### HTTP 5xx fault service (Day 4)

- `cmd/fault-http` / `internal/faulthttp`: real HTTP service on `:9105` with `/api` gateway, `/backend`, `/admin/mode` and `/metrics`. `timeout` mode returns 504 with zero retries; `retry_storm` returns 500 with 4 backend attempts and 3 upstream retries per client request.
- `KubeHTTP5xxFault` fires on the `/api` 5xx ratio (>20% with 5xx rate >0.1/s, for 10s); real load fired the alert and the gateway accepted an `http_5xx` event. Details: [docs/http-5xx-acceptance.md](http-5xx-acceptance.md).

### Executor and Postgres audit (Day 5)

- `cmd/executor` / `internal/executor`: consumes `actions` (manual commits, group `executor`), validates the action contract, persists one row per `action_id`, and enforces the state machine `proposed -> pending_approval -> approved -> executed` (or `rejected`/`failed`). Duplicate deliveries are ignored (no second execution); approve/reject are idempotent; execution is **simulated only** (`SimulatedExecutor`) and every audit row records that no external change was made.
- Approval API: `GET /healthz`, `GET /actions/{id}`, `POST /actions/{id}/approve`, `POST /actions/{id}/reject`, `GET /audit` (default `:18070`); metrics on `:9106` (`edap_executor_actions_total{state}`, `edap_executor_duplicates_total`, approvals/executions counters).
- Postgres 16 (`deploy/postgres/migrations/001_init.sql`, Compose service on host port 5433) stores action state and append-only audit rows. An in-memory store is used for unit tests; 11 integration tests run against the real Compose Postgres.
- Verified with the real action produced by the live agent (`action_id 5a372e58-...`): ingest → `pending_approval` → API approve → simulated `executed`; a duplicate redelivery added `duplicate_delivery` audit but kept one execution. Details: [docs/executor.md](executor.md). Default policy waits for manual approval; `EXECUTOR_AUTO_APPROVE=true` is the explicit automated-evaluation mode.
- Remaining: the Compose executor image build was not completed in this environment (host binary was exercised against Compose Kafka+Postgres); the service definition is validated by `docker compose config`.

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
| `actions` | 3 | incident id | agent consumer | executor (group `executor`) |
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
- Fault HTTP service (`:9105`): `edap_http_requests_total{route,code}`, `edap_http_request_duration_seconds{route}`, `edap_http_upstream_retries_total{route}`.
- Prometheus in kind scrapes `host.docker.internal:9101`, `:9102`, `:9103` and `:9105` through `additionalScrapeConfigs` in the Helm values; tool-service `:9104` and vLLM `:8000` scrape targets are still to be wired.
- Grafana dashboards: the preview pipeline board and the four-board set (overview, Kafka/lag, HTTP 5xx/API, vLLM) are provisioned from ConfigMaps; see `docs/grafana.md`.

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

## vLLM, evaluation and Tier 3 (2026-12-19)

- **vLLM/TTFT**: vLLM 0.31.0 serves Qwen2.5-1.5B-Instruct on host `:18080`
  (`edap-vllm:0.31.0`, GPU worker image + pip; see [vllm-ttft.md](vllm-ttft.md)).
  Prometheus scrapes `host.docker.internal:18080`; `VLLMTTFTDegradation` uses
  `vllm:time_to_first_token_seconds_bucket` P95 > 0.25s for 15s. `ttft-01`
  (concurrency queueing: 32 running / 32 waiting) and `ttft-02` (KV-cache
  pressure with 48 unique 8000-char prompts: KV ~91–98%, 16 waiting) both fired
  and were captured/evaluated. `--disable-log-stats` must be off or vLLM emits
  no engine metrics; the KV gauge is `vllm:kv_cache_usage_perc`.
- **Evaluation**: `eval/live_eval.py` keeps each real fault active while its 12
  tasks (4 arms × 3 rounds) diagnose it; raw events are replayed through the
  real aggregator on/off immediately. 192 tasks, 384 diagnoses, 2,379 LLM calls;
  RAG-on 100% root-cause; RAG-off 95.8%/97.9%; citation 100% vs 0%; aggregation
  cuts calls ~2.95×. Harness fixes: label filters for same-alertname scenarios,
  sustained-clear waits for rate alerts, 5-minute window alignment. Details:
  [eval-results.md](eval-results.md), [eval/README.md](../eval/README.md).
- **Tier 3**: `deploy/helm/edap` deploys the Go/Python services into kind using
  the Compose Kafka KIND listener (`host.docker.internal:29093`), Redis/Postgres
  via host.docker.internal, ServiceMonitors, and a KEDA ScaledObject for the
  aggregator (0..3 replicas on `aggregator-k8s` lag). Kafka runtime monitoring
  runs kafka-exporter on `:9308`, scraped by the existing Prometheus, with
  `alerts/tier3-kafka-runtime.yaml` and a fifth Grafana board. See
  [tier3.md](tier3.md) for the live evidence and remaining gaps.

## Tier 2 additions (2026-12-19)

- **RAG**: `RAG_VECTOR_STORE=qdrant` backend (live Qdrant 1.15.5, 287 points
  on the 287 snapshot; 33/33 top-5 citation parity with Chroma on the 214-chunk
  snapshot; Chroma remains default and is live at 291 chunks/22 sources); top-k
  3/5/8 tuning → keep 5; real `ragas==0.4.4` n=24 (faithfulness 0.8237 n=21,
  answer relevancy 0.6774, context precision 0.7247, context recall 0.8333;
  n=12 baseline recall 0.9167). See [rag.md](rag.md), [ragas.md](ragas.md).
- **Reliability**: `cmd/dlq-replay` (dry-run/limit/repair/requeue with
  provenance) and a 331/331-check real-Kafka suite: mid-stream hard kill/restart
  (120/120 incidents, 0 lost/dupes, ~22 s recovery), duplicate delivery,
  committed-offset replay, poison→DLQ→replay. See [reliability.md](reliability.md).
- **Load + platform self-observability**: k6 v1.8.3 (300 events/30 s, 300×202,
  p95 18.9 ms, 0 lost, 6→6 actions, duplicate action rate 0; [loadtest.md](loadtest.md));
  six `platform-self` alerts + six runbooks, two fired/resolved live
  ([platform-observability.md](platform-observability.md)).
- **Engineering**: Makefile (`test/lint/build/up/down/eval/demo/docs/tier3-*`) and
  GitHub Actions CI (Go vet/test/build, Python ruff+unit, YAML/harness syntax).

## P0/P1 follow-up additions (2026-12-19–20)

- **Real execution**: opt-in Kubernetes remediation backend behind the existing
  approval state machine — `patch_resources` / `scale_deployment` /
  `rollback_deployment`, OPA Rego allow/deny, post-action verification
  (generation/replicas/pods), approval UI + webhook notify, MTTR/rollback/
  verification metrics, least-privilege RBAC. Real agent action on pending-cpu:
  CPU 100→2, verified Running in 521 ms; default remains simulated
  ([remediation.md](remediation.md)).
- **Memory/correlation**: structured remediation fields (`operation`, `namespace`,
  `deployment`, `params`) in the agent contract; case memory + executor feedback;
  correlator grouping incidents by workload within a window. Full live storm:
  6 alerts → 3 correlated (storm A 3→1), precision/recall 1.0, correlated agent
  root cause correct ([memory.md](memory.md), [correlation.md](correlation.md)).
- **RAG productionization**: 291-chunk live Chroma/Qdrant index (measured snapshot
  217; earlier 287), stale detection +
  reindex/rollback, hybrid BM25+dense (dense default), embedding cache + 12 ONNX
  threads, citation validator + evidence gate + retrieval trace, RAGAS n=24
  ([rag.md](rag.md), [ragas.md](ragas.md)).
- **Observability**: 66 recording + 12 burn rules / 6 SLOs / `edap-slo` board;
  Loki + Promtail logs; paging route to a local sink with live SLO/Platform/Kafka
  pages; *Fault→gateway route preserved ([slo.md](slo.md), [logs.md](logs.md)).
- **Security**: prompt-injection/unauthorized-action/poisoned-memory/robustness/
  executor-auth evaluation, 38/38 cases, 3 documented gaps ([security.md](security.md)).
- **Cloud (static only)**: Terraform AWS (VPC/EKS/MSK/RDS/ElastiCache/ECR/IAM/
  Secrets), ArgoCD app-of-apps + overlays, prod PDB/NetworkPolicy/ExternalSecret,
  GHCR release with SBOM/scan/sign ([cloud.md](cloud.md)).
- **MCP hardening (done, 2026-12-20)**: bearer auth (`MCP_AUTH_TOKEN`, 401 on
  shared `:18065` without token), 20 runbook resources + 2 prompts, traceparent
  through MCP→gRPC (15-span MCP trace; 61-span full diagnosis), official `mcp`
  1.30.0 + langchain adapter compatibility; OAuth 2.1 and Go tool-service
  instrumentation remain future gaps ([mcp-hardening.md](mcp-hardening.md)).

## Next steps (expanded plan)

- **Day 3 (12/19, largely done ahead of schedule):** kind + kube-prometheus-stack +
  real alert chain verified 2026-12-18 ([docs/kind-acceptance.md](kind-acceptance.md));
  gRPC tool service + FastMCP server verified live ([docs/mcp-acceptance.md](mcp-acceptance.md));
  LangGraph agent + FastAPI + Kafka consumer implemented and live-verified with
  DeepSeek ([docs/agent-progress.md](agent-progress.md)).
- **Day 4 (in progress):** RAG (Chroma, real runbooks, citations) verified live
  ([docs/rag.md](rag.md)); 16 scenarios + 4 negatives defined; real HTTP 5xx service and
  alert verified ([docs/http-5xx-acceptance.md](http-5xx-acceptance.md)); six of eight
  fault classes exercised end-to-end ([docs/fault-matrix.md](fault-matrix.md)).
- **Day 5 (done):** Go executor approval/audit with Postgres verified
  ([docs/executor.md](executor.md)); five Grafana boards live (vLLM board live
  since 12/19, Kafka runtime board from Tier 3: [docs/grafana.md](grafana.md));
  vLLM `/metrics` + TTFT verified ([docs/vllm-ttft.md](vllm-ttft.md)).
- **Day 6 (done):** `capacity_plan` verified ([docs/capacity-plan.md](capacity-plan.md));
  all 8 fault classes / 16 scenarios real-triggered; Tier 3 Helm/KEDA/Kafka
  runtime [docs/tier3.md](tier3.md).
- **Day 7 (done):** 192-task live evaluation + 4 negatives ([docs/eval-results.md](eval-results.md));
  negatives include a live unauthorized-request rerun; reliability/DLQ replay,
  RAGAS/top-k and Qdrant completed as Tier 2 items.
- **Day 8 (12/24):** README/demo/resume/interview material; core freeze.
  Delivered early: [docs/demo.md](demo.md) + tested `scripts/demo_90s.ps1`,
  [docs/resume.md](resume.md); a narrated screen recording remains manual.
- **Tier 2 (complete, 2026-12-19; target 12/27):** Postgres, Qdrant switch
  (33/33 parity), real RAGAS subset + top-k tuning, reliability suite + DLQ
  replay CLI, Makefile/CI, k6 load test, platform self-observability
  alerts/runbooks and OpenTelemetry+Tempo (W3C traceparent in Kafka headers,
  17-span live trace) — all verified 2026-12-19.
- **Tier 3 (committed, 12/28–29):** Helm chart + KEDA and Kafka runtime
  monitoring implemented and verified live on 2026-12-19 (rollout pulled forward).
- **Tier 4 (unscheduled, documented):** Flink/Spark, Hadoop, Temporal, Schema Registry /
  Connect, Kafka EOS, ClickHouse, OPA, Streamlit console.
- **Verified 2026-12-19:** all 8 fault classes / 16 scenarios real-triggered;
  vLLM TTFT (queueing + KV-cache pressure); 192-task live evaluation (RAG-on
  100%, RAG-off 95.8%/97.9%, aggregation −66% LLM calls); 4/4 negatives;
  capacity planning; Tier 2 complete (Qdrant/RAGAS/top-k, reliability/DLQ,
  k6, platform alerts, OpenTelemetry+Tempo with a 17-span trace across 4
  services); Tier 3 Helm + KEDA 0→N→0 scaling + kafka-exporter runtime
  monitoring; six Grafana boards (five metric + tracing). Remaining: the
  narrated demo recording and Tier 4 candidates.

See [docs/roadmap.md](roadmap.md) for the public roadmap and acceptance criteria.
