# Event-Driven AIOps Agent Platform (EDAP)

> Repository: <https://github.com/BOSS-Dominic/Event-Driven-Agent>

![EDAP live Grafana dashboard](docs/images/grafana-edap-pipeline.png)

*Live Grafana dashboard of the EDAP event pipeline — real Prometheus scrapes of the Go services (`:9101`/`:9102`/`:9103`) after real Kubernetes faults were delivered through Alertmanager. The board definition is in [deploy/grafana/dashboards/edap-pipeline.json](deploy/grafana/dashboards/edap-pipeline.json).*

## Results at a glance — 192 live tasks

16 real fault scenarios × 3 rounds × 4 arms (RAG on/off × aggregation on/off); each fault stayed active while its 12 tasks ran. 384 diagnoses, 2,379 LLM calls, 4/4 negatives. Full table, method and error analysis: [docs/eval-results.md](docs/eval-results.md).

| Arm | Root-cause accuracy | Tool-set exact | Citation hit | Avg LLM calls/task | LLM calls (total) |
|---|---:|---:|---:|---:|---:|
| aggregation ON + RAG ON | **100%** | **81.2%** | **100%** | 6.35 | 305 |
| aggregation ON + RAG OFF | 97.9% | 0% | 0% | 6.21 | 298 |
| aggregation OFF + RAG ON | **100%** | **81.2%** | **100%** | 18.92 | 908 |
| aggregation OFF + RAG OFF | 95.8% | 0% | 0% | 18.08 | 868 |

**Read:** RAG gives 100% root-cause accuracy and runbook citations on every task; aggregation-on cuts LLM calls by 66% (~2.95×) at equal or better accuracy. Main remaining failures are 3 RAG-off misses (`lag-01` slow consumer ×2, `http5xx-02` retry storm ×1). `tool_exact=0` for RAG-off is mechanical (the expected core tool set includes `search_runbook`); mean tool recall is 51–55% vs 94.3%.

**Prompt-change check (`2026-12-19.2`):** a 16-scenario × 1-round × RAG-on/agg-on live smoke on 2026-12-20 diagnosed **16/16** correctly — 100% root cause, 100% evidence and citation, tool-exact 75% (12/16), mean tool recall 92.7%, 106 LLM calls, 0 errors; 4/16 emitted structured remediation actions. E2 (prompt `2026-12-19.1`) remains the official 192-task result; this smoke only checks that the post-E2 prompt (structured remediation, memory, citation tool) still handles all 16 scenarios. See [docs/eval-results-p2.md](docs/eval-results-p2.md).

### Post-freeze P0/P1 extensions (2026-12-19–20)

After the core/Tier 1–3 baseline, a bounded P0/P1 follow-up closed the biggest production gaps. Plan, status and resume notes: [docs/p0-p1-plan.md](docs/p0-p1-plan.md).

- **Real Kubernetes execution closed loop (P0-A)**: opt-in `EXECUTOR_BACKEND=kubernetes` with OPA Rego policy, `patch_resources`/`scale_deployment`/`rollback_deployment`, post-action verification, approval console + webhook notify, MTTR/rollback/verification metrics and least-privilege RBAC. A real LLM-emitted `patch_resources` action on the pending-cpu fault was approved, patched Kubernetes (CPU 100→2), and verified Running in 521 ms; OPA denied 3 unsafe actions with no cluster change; scale and rollback were verified live. Default remains simulated. See [docs/remediation.md](docs/remediation.md).
- **Structured remediation + incident memory/feedback + multi-alert correlation (P0-B)**: prompt `2026-12-19.2` emits structured operations; cases are stored/retrieved (`.edap/memory`) with feedback from executor outcomes; the correlator groups storms by workload/window. Live storm: **6 alerts → 3 correlated incidents** (storm A 3→1, −66.7%), precision/recall 1.0, correlated agent root cause correct with `rollback_deployment`. A small memory A/B (n=4) showed **no accuracy/latency lift** (both 4/4) — reported honestly. See [docs/memory.md](docs/memory.md), [docs/correlation.md](docs/correlation.md).
- **RAG productionization**: live Chroma/Qdrant at **291 chunks/22 sources** (measured snapshot 217), stale-index detection and reindex/rollback, hybrid BM25+dense (ties dense on 39 queries → dense stays default), cache + 12 ONNX threads (embedding 478 ms → 18 ms; search cold 21 ms/warm 1.8 ms), citation validator + evidence gate + retrieval trace, RAGAS n=24 (faithfulness 0.8237 n=21, recall 0.8333). See [docs/rag.md](docs/rag.md), [docs/ragas.md](docs/ragas.md).
- **SLO/error-budget + logs + paging (P1-E)**: 66 recording + 12 burn rules, 6 SLOs, `edap-slo` board (39 panels, 78/78 queries with data); Loki/Promtail log shipping; real paging route to a local sink with live `SLOAggregatorSettleHealthFastBurn`, `PlatformAggregatorDLQGrowth` and `KafkaExporterDown` pages. See [docs/slo.md](docs/slo.md), [docs/logs.md](docs/logs.md), [docs/platform-observability.md](docs/platform-observability.md).
- **Security/robustness (P1-F)**: **38/38** cases passed (prompt injection 3/3, unauthorized actions 5/5, poisoned memory 2/2, LLM/MCP/tool outage 14/14, executor bearer auth 9/9+5/5) with 3 documented gaps; re-baselined on prompt `2026-12-19.2` on 2026-12-20. See [docs/security.md](docs/security.md).
- **MCP hardening (P1-G)**: bearer auth (`MCP_AUTH_TOKEN`; 16/16 raw checks, unauthenticated shared `:18065` now 401), agent client header + per-call traceparent interceptor, **20 runbook resources + 2 prompts** via the official `mcp` 1.30.0 client, and trace context through MCP→gRPC (15-span MCP trace; full `/diagnose` 61 spans across agent→MCP→gRPC clients; Go tool-service itself remains uninstrumented). 68 new tests; full Python suite 204 passed/45 skipped. OAuth 2.1/per-user auth is future; shared `:18065` runs auth-on. See [docs/mcp-hardening.md](docs/mcp-hardening.md).
- **Cloud-ready AWS package (P1-D, static-validated)**: Terraform (VPC/EKS/MSK/RDS/ElastiCache/ECR/IAM/Secrets), ArgoCD app-of-apps + overlays, prod Helm values/PDB/NetworkPolicy/ExternalSecret, GHCR release workflow with SBOM/scan/sign. `terraform validate`, helm/kubeconform/kustomize/actionlint pass; follow-up also renders ESO 2.15.0/KEDA 2.21.2/kube-prometheus-stack 96.8.2 with our values (kubeconform clean), commits a multi-platform `.terraform.lock.hcl`, and wires the real executor (RBAC/policy/token secret) into values-prod. **No AWS resources, ArgoCD sync or release-workflow run**; no demo workloads are synced into `faults`. See [docs/cloud.md](docs/cloud.md).

![EDAP architecture](docs/images/architecture.svg)

*Architecture at a glance — green = implemented and verified, dashed = planned Tier 4. Regenerate with `python scripts/render_architecture.py`.*

An event-driven AIOps agent platform for real incident triage and operations:

```
Alertmanager / real faults (kind, HTTP 5xx, Kafka lag, vLLM TTFT)
        -> Kafka (raw_events)
        -> Go gateway -> Go aggregator (idempotency, 5-minute window dedupe, retry, DLQ)
        -> Kafka (incidents)
        -> Python LangGraph agent (RAG + MCP/gRPC read-only tools + guardrails)
        -> Kafka (actions) -> Go executor (approval state machine + Postgres audit)
```

**Demo and interviews:** [docs/demo.md](docs/demo.md) (90-second and 5-minute script), [docs/resume.md](docs/resume.md) (role-specific bullets + interview Q&A).

**No mock data in the final path**: Kubernetes faults are real faults in a kind cluster, metrics come from Prometheus/kube-state-metrics/vLLM, and the knowledge base uses real runbooks/benchmark notes. Unit tests use stubs; demo/eval do not. All 16 fault scenarios were real-triggered and evaluated live on 2026-12-19 (192 tasks; [docs/eval-results.md](docs/eval-results.md)).

## Current status

Implemented and verified locally on 2026-12-18–20 (acceptance records: [day2](docs/day2-acceptance.md), [kind](docs/kind-acceptance.md), [MCP](docs/mcp-acceptance.md), [agent](docs/agent-progress.md), [RAG](docs/rag.md), [RAGAS/top-k](docs/ragas.md), [fault matrix](docs/fault-matrix.md), [HTTP 5xx](docs/http-5xx-acceptance.md), [executor](docs/executor.md), [Grafana](docs/grafana.md), [vLLM/TTFT](docs/vllm-ttft.md), [evaluation](docs/eval-results.md), [capacity plan](docs/capacity-plan.md), [reliability](docs/reliability.md), [k6](docs/loadtest.md), [platform observability](docs/platform-observability.md), [OpenTelemetry/Tempo](docs/otel.md), [Tier 3](docs/tier3.md), [real remediation](docs/remediation.md), [memory](docs/memory.md), [correlation](docs/correlation.md), [SLO](docs/slo.md), [logs](docs/logs.md), [security](docs/security.md), [MCP hardening](docs/mcp-hardening.md), [cloud](docs/cloud.md), [P2 smoke](docs/eval-results-p2.md), [P0/P1 plan](docs/p0-p1-plan.md)):

- **Go gateway** (`cmd/gateway`): Alertmanager webhook -> deterministic normalized events -> Kafka `raw_events`. Returns 503 when the broker write fails so Alertmanager retries; `event_id` is deterministic on the alert so retries are safe.
- **Go aggregator** (`cmd/aggregator`): manual offset commit, Redis idempotency per `event_id`, 5-minute fingerprint window suppression, bounded retries with exponential backoff, `dead_letter` topic, incident emission into `incidents`.
- **Docker Compose stack**: Kafka (KRaft, single node, 3 partitions on event topics), Redis, one-shot topic bootstrap, gateway and aggregator images.
- **Lag exporter** (`cmd/lag-exporter`): a separate stateless process that polls the Kafka consumer-group lag through the admin API and exposes it on `:9103`. It stays up when the aggregator is down, which is exactly when lag matters most.
- **Prometheus metrics** on `:9101` (gateway), `:9102` (aggregator) and `:9103` (lag exporter).
- **Unit tests** for alert parsing, idempotency/window logic, retries, DLQ, Redis markers, the webhook handler and the manual-commit consume loop/commit retries.
- **Fault matrix + scenario set**: 8 classes × 2 variants = 16 scenarios and 4 negatives in [scenarios/scenarios.yaml](scenarios/scenarios.yaml); 10 real fault manifests, the `fault-http` service, a CPU-throttled lag burst and real vLLM loads. **All 16 scenarios were real-triggered and captured on 2026-12-19** (`pod_pending` ×2, `crashloop` ×2, `oom_killed` ×2, `image_pull` ×2, `pvc_pending` ×2, consumer-lag ×2, HTTP 5xx ×2, TTFT ×2). Alert rules, Alertmanager route and Helm values point at the gateway; evidence and rule fixes: [docs/fault-matrix.md](docs/fault-matrix.md).
- **Real kind alert chain** (verified 2026-12-18–19): kind v1.37.0 + kube-prometheus-stack + kube-state-metrics; real faults produced firing alerts, which Alertmanager delivered to the gateway and the aggregator turned into the matching incidents in Kafka. Verified classes: `pod_pending` (2), `crashloop` (2), `oom_killed` (2), `image_pull` (2), `pvc_pending` (2), consumer-lag (slow at 1% CPU + 800-event burst; consumer down), `http_5xx` (timeout 504 and retry storm 500), TTFT (concurrency queueing and KV-cache pressure). Alert-rule fixes (PVC-blocked pods excluded from Pending, KSM pod label removed from PVC alerts, crashloop restart-based rule, lag grouping) are in [docs/fault-matrix.md](docs/fault-matrix.md).
- **Go gRPC tool service** (`cmd/tool-service`): read-only Prometheus/Kubernetes/capacity tools behind Protobuf; auth, namespace allowlist, rate limiting, timeouts and audit logging interceptors. Unit-tested and exercised against the live kind Prometheus/Kubernetes API.
- **Python tool layer** (`python/src/edap`): typed gRPC client + FastMCP server exposing six tools: `query_metrics`, `k8s_describe`, `k8s_logs`, `k8s_events`, `search_runbook`, `calculate_capacity`. Live MCP → gRPC checks passed on 2026-12-18 (see [docs/mcp-acceptance.md](docs/mcp-acceptance.md)).
- **Runbook RAG (Day 4 + P0/P1 productionization)**: local Chroma index over real runbooks + benchmark reports + architecture + platform/SLO runbooks — **291 chunks / 22 sources live**, 217-chunk measured snapshot for RAGAS/top-k/hybrid; 800/120 heading-aware chunking, ONNX all-MiniLM-L6-v2 with 12 threads + query cache; `search_runbook` returns `file#section` citations plus citation validation/evidence gate; hybrid BM25+dense available but dense remains default; Qdrant switchable; retrieval trace persisted. RAGAS n=24: faithfulness 0.8237 (n=21), answer relevancy 0.6774, context precision 0.7247, context recall 0.8333. 20 Chroma + 29 Qdrant + 44 productionization tests; live DeepSeek runs cited runbook sections. See [docs/rag.md](docs/rag.md) and [docs/ragas.md](docs/ragas.md).
- **Diagnosis agent + FastAPI + Kafka consumer + live LLM (Day 3–4)**: LangGraph `agent → tools → finalize` loop over the MCP tools, Pydantic `Diagnosis` with mandatory evidence/severity/suggestion, guardrails (allowlist, step budget, truncation, approval forcing, RAG on/off switch), FastAPI `GET /healthz` / `POST /diagnose`, and a manual-commit `incidents → agent → actions` consumer with deterministic `action_id` and retry/re-seek. Verified live with DeepSeek `deepseek-chat` (prompt `2026-12-18.2`) on real kind incidents, including RAG citations; the consumer produced a real action for a `pvc_pending` incident in 9.9s. 48 Python tests pass (24 unit + 24 live integration). Details: [docs/agent-progress.md](docs/agent-progress.md).
- **HTTP 5xx fault service**: `cmd/fault-http` (`:9105`) with real `timeout` (504, no retries) and `retry_storm` (500, 4 backend attempts, 3 retries per client request) modes; `KubeHTTP5xxFault` fired on real load and produced an `http_5xx` incident. Evidence: [docs/http-5xx-acceptance.md](docs/http-5xx-acceptance.md).
- **Go executor + Postgres audit (Day 5)**: consumes `actions`, validates the contract, stores one action state row per `action_id`, enforces `proposed → pending_approval → approved → executed` (or `rejected`/`failed`), and exposes HTTP approval/audit APIs; execution is **simulated only** and idempotent. A real action from the live Python consumer was ingested, approved via the API, simulated-executed, and a duplicate redelivery was ignored with the execution count unchanged; 80 executor tests pass, including 11 against real Compose Postgres 16. The executor image build was not completed (host binary was verified against Compose Kafka/Postgres). Details: [docs/executor.md](docs/executor.md).
- **Grafana boards** (provisioned from ConfigMaps): Event Pipeline overview, Kafka & Consumer Lag, HTTP 5xx & API Health, vLLM Serving (live with real vLLM metrics; see [docs/vllm-ttft.md](docs/vllm-ttft.md)), the Tier 3 Kafka Runtime board (kafka-exporter broker/consumer-group view; see [docs/tier3.md](docs/tier3.md)), the P1 **SLO & Error Budget** board ([docs/slo.md](docs/slo.md)) and the Tier 2 **EDAP - Tracing** board backed by Tempo ([docs/otel.md](docs/otel.md)); Loki logs are queryable through the `loki` datasource ([docs/logs.md](docs/logs.md)). Screenshot at the top; inventory, queries and evidence: [docs/grafana.md](docs/grafana.md).
- **Alert routing note (Tier 3):** the main fault chain (`Kube*Fault`, `VLLMTTFTDegradation`, `KubeHTTP5xxFault`, `KubeKafkaConsumerLagFault`) is routed by Alertmanager to the gateway and creates incidents. Tier 3 Kafka runtime alerts (`KafkaExporterDown`, `KafkaConsumerGroupLagHigh`, ...) deliberately route to the `null` receiver, so they fire in Prometheus/Alertmanager and are verified via the API/board but do not create agent incidents; extending the webhook matcher is a one-line follow-up. This keeps the tested fault chain unchanged.
- **vLLM + TTFT (Day 5)**: vLLM 0.31.0 serves Qwen2.5-1.5B-Instruct on `:18080` (Prometheus target up); observed `vllm:time_to_first_token_seconds_bucket`, `vllm:num_requests_waiting`, `vllm:kv_cache_usage_perc`; real `VLLMTTFTDegradation` fires for concurrency queueing (TTFT P95 2.42s) and KV-cache pressure with unique long prompts (TTFT P95 ~7s, KV ~91–98%). Details: [docs/vllm-ttft.md](docs/vllm-ttft.md).
- **192-task evaluation (Day 6)**: 16 real fault scenarios × 3 rounds × 4 arms (RAG on/off × aggregation on/off), live per-scenario so evidence exists during diagnosis; 384 diagnoses, 2,379 LLM calls. RAG-on 100% root-cause under both aggregation settings; RAG-off 95.8%/97.9%; citation 100% vs 0%; tool exact 81.2% vs 0%; aggregation-on cuts LLM calls by 66% (~2.95×) with accuracy preserved; 4/4 negative samples show the expected behaviour. Details: [docs/eval-results.md](docs/eval-results.md).
- **Capacity planning**: real agent + `calculate_capacity` MCP/gRPC tool on a KV-cache-bound request (30 QPS, 300 tok/req, 20% headroom, 40 GB KV / 16 GB per replica): 3 replicas (throughput-only 1), current 1 below; cites benchmark and runbook; all 6 checks pass ([docs/capacity-plan.md](docs/capacity-plan.md)).
- **Reliability + DLQ replay (Tier 2)**: real-Kafka reliability suite **331/331 checks** ([docs/reliability.md](docs/reliability.md)): 120-event mid-stream hard kill/restart (120/120 incidents, 0 lost, 0 duplicates, ~22 s recovery), duplicate-delivery semantics (processed 2 / duplicate 2 / suppressed 2), committed-offset replay (0 extra incidents), and poison→DLQ→`dlq-replay` (new `cmd/dlq-replay`, dry-run/limit/repair/requeue, provenance verified across 3 fingerprints × 3 windows); 18 Go tests.
- **k6 load test + platform self-observability (Tier 2)**: k6 v1.8.3; 300 events/30 s at 10 req/s → 300/300 HTTP 202, p95 18.9 ms, 0 lost events, 6 incidents → 6 actions, duplicate action rate 0, lag 0 at peak ([docs/loadtest.md](docs/loadtest.md)); new 6-alert `platform-self` PrometheusRule with 6 runbooks, two alerts fired/resolved live ([docs/platform-observability.md](docs/platform-observability.md)).
- **RAG backends, RAGAS and top-k (Tier 2)**: Qdrant switch (`RAG_VECTOR_STORE=qdrant`) with **33/33 top-5 citation parity** against Chroma on the 214-chunk snapshot; Chroma and Qdrant are both live at **291 chunks / 22 sources** with the same digest; top-k 3/5/8 tuning keeps default 5 (agent citation hit 93.8% @3 → 100% @5/8); real `ragas==0.4.4` subset expanded to **n=24** (DeepSeek judge) — faithfulness **0.8237** (n=21), answer relevancy 0.6774, context precision 0.7247, context recall **0.8333** (n=12 baseline 0.9167); see [docs/ragas.md](docs/ragas.md) and [docs/rag.md](docs/rag.md).
- **OpenTelemetry + Tempo tracing (Tier 2)**: W3C `traceparent` carried in real Kafka record headers across gateway → aggregator → agent consumer → tools → actions → executor; one live **17-span trace across 4 services** (plus 9 tool spans), Tempo 2.7.2 + Grafana datasource/tracing board, known traceparent honored; tracing is opt-in and a strict no-op when the OTLP endpoint is unset ([docs/otel.md](docs/otel.md), [docs/grafana.md](docs/grafana.md)).

Status 2026-12-20: event chain, tool service/MCP, live agent, RAG (291-chunk live index / Qdrant / RAGAS n=24 / top-k), executor approval/audit + **real Kubernetes remediation closed loop**, incident memory/feedback + **multi-alert correlation storm**, all 8 fault classes, vLLM/TTFT, the 16×3×4 evaluation, capacity planning, reliability/DLQ replay, k6, platform observability, SLO/error-budget + Loki logs + paging, **OpenTelemetry/Tempo tracing**, security/robustness 38/38, **Tier 3 (Helm + KEDA lag scaling + Kafka runtime monitoring)** and a **cloud-ready AWS/GitOps/release package (static-validated)** are verified with real services and the real model. **Tier 2 is complete**; remaining items are the narrated 90-second recording (tested script + [docs/demo.md](docs/demo.md) ready), actually applying the cloud/GitOps package (no cloud credentials used), and OAuth 2.1/per-user MCP auth (bearer auth is live). See [docs/p0-p1-plan.md](docs/p0-p1-plan.md). The Go module path matches the GitHub repository.

The expanded plan is in [docs/roadmap.md](docs/roadmap.md). In short: the **core full version** (Go gRPC tool service behind MCP, Python LangGraph agent, real Prometheus/K8s tools, guardrails, RAG over real runbooks, Go executor with approval/audit, `capacity_plan`, vLLM metrics, 16×3×4 evaluation, reliability tests, Grafana, demo/resume) is frozen on 2026-12-24; **Tier 2 is complete (2026-12-19)** — Postgres, Qdrant, RAGAS/top-k, reliability/DLQ replay, OpenTelemetry+Tempo, Makefile/CI, k6 and platform self-observability; **Tier 3 prioritizes Helm + KEDA and Kafka runtime monitoring** (committed, 2026-12-28–29); the **P0/P1 follow-up (2026-12-19–20)** adds real K8s remediation, memory/correlation, RAG productionization, SLO/Loki/paging, security evaluation and a cloud-ready package. Flink, Spark, Hadoop, Temporal, Kafka EOS/Schema Registry and the Streamlit console are documented as unscheduled Tier 4 candidates. The 16 scenarios / 192 runs count is unchanged.

## Developer tasks (Makefile + CI)

`make test` runs Go vet/test/build plus the Python unit tests; `make lint`,
`make build`, `make up/down`, `make eval`, `make negatives`, `make capacity`,
`make docs` and `make tier3-images` / `tier3-deploy` are available (see the
`Makefile`; on Windows set `PYTHON=.venv/Scripts/python.exe` or use the
PowerShell scripts). GitHub Actions `.github/workflows/ci.yml` runs Go
vet/test/build, Python ruff + unit tests, and YAML/harness syntax on push/PR;
live integration and the 192-task evaluation are intentionally local/opt-in
because they need kind, Kafka, Prometheus and a real LLM.

## Quick start (Go pipeline, Docker Compose)

Requirements: Docker Desktop. The first build pulls `golang:1.27-alpine` and `apache/kafka` and compiles the Go binaries.

```bash
docker compose -f deploy/compose.yml up -d --build
docker compose -f deploy/compose.yml ps
curl -sS http://localhost:18000/healthz
```

Services:

| Service | Host port | Purpose |
|---|---|---|
| `gateway` | 18000 | Alertmanager webhook `/webhook`, health `/healthz` |
| `gateway` | 9101 | Prometheus metrics |
| `aggregator` | 9102 | Prometheus metrics |
| `lag-exporter` | 9103 | Prometheus metrics with `edap_consumer_lag` (stays up when the aggregator is down) |
| `kafka` | 29092 | Kafka for host-run clients (`localhost:29092`); in-network address is `kafka:9092` |
| `redis` | 6380 | Redis for host-run clients (`localhost:6380`); in-network address is `redis:6379` |
| `kafka-init` | — | One-shot topic creation (`raw_events`, `incidents`, `actions` = 3 partitions; `dead_letter` = 1) |

Port 18000 (not 9000) is the default webhook port because 9000 can fall inside a Windows Hyper-V excluded port range on the author's machine; see troubleshooting. Redis is published on 6380 so the project can run next to other local stacks that already bind 6379.

Kafka topic data (`kafka-data` volume) and Redis markers (`redis-data` volume) persist across `docker compose down`/`up`, so consumers resume from committed offsets and idempotency markers stay aligned with the broker data. Use `docker compose -f deploy/compose.yml down -v` when you want a completely clean slate (this wipes both).

### Verify the event chain by hand

> On Windows, `curl` in PowerShell is an alias for `Invoke-WebRequest`; use
> `curl.exe` when copying the bash commands below, or use `Invoke-WebRequest`
> directly. The repository was verified with PowerShell's `Invoke-WebRequest`.

Send the same alert twice (simulating an Alertmanager retry):

```bash
curl -sS -X POST http://localhost:18000/webhook \
  -H 'Content-Type: application/json' \
  --data-binary @scripts/examples/alertmanager-pod-pending.json
# repeat the same command
```

Read the output topics (real Kafka, no extra client needed):

```bash
docker compose -f deploy/compose.yml exec kafka \
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic incidents --from-beginning --timeout-ms 4000
```

Expected after two identical posts: two `raw_events` records (same `event_id`), **one** incident, and in the aggregator metrics `outcome="processed"` = 1, `outcome="duplicate"` = 1.

Send a **different** alert with the same fingerprint inside the same 5-minute window (simulating a repeat of the same fault):

```bash
curl -sS -X POST http://localhost:18000/webhook \
  -H 'Content-Type: application/json' \
  --data-binary @scripts/examples/alertmanager-pod-pending-again.json
```

Expected: no new incident; `outcome="suppressed"` increments. Change the pod name to create a new fingerprint and you get a new incident.

Poison message -> dead letter:

```bash
printf '{broken-json\n' | docker compose -f deploy/compose.yml exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic raw_events

docker compose -f deploy/compose.yml exec kafka \
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic dead_letter --from-beginning --timeout-ms 4000
```

Expected: a `DeadLetter` envelope with `attempts: 0`, an error string, and `raw_payload: "{broken-json\n"` (or the invalid JSON preserved).

Inspect metrics:

```bash
curl -sS http://localhost:9102/metrics | grep '^edap_'
curl -sS http://localhost:9101/metrics | grep '^edap_'
curl -sS http://localhost:9103/metrics | grep '^edap_consumer_lag'   # lag exporter
```

```powershell
# PowerShell has no grep; use Select-String
(Invoke-WebRequest http://localhost:9102/metrics -UseBasicParsing).Content -split "`n" | Select-String '^edap_'
(Invoke-WebRequest http://localhost:9103/metrics -UseBasicParsing).Content -split "`n" | Select-String '^edap_consumer_lag'
```

Check the consumer group offsets / lag:

```bash
docker compose -f deploy/compose.yml exec kafka \
  /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group aggregator
```

### Run the Go services on the host instead (optional)

Stop the Compose gateway/aggregator/lag-exporter first so the ports are free:

```bash
docker compose -f deploy/compose.yml stop gateway aggregator lag-exporter
```

Then:

```bash
# terminal 1
KAFKA_BOOTSTRAP=localhost:29092 HTTP_ADDR=:18000 METRICS_ADDR=:9101 go run ./cmd/gateway

# terminal 2
KAFKA_BOOTSTRAP=localhost:29092 REDIS_ADDR=localhost:6380 METRICS_ADDR=:9102 go run ./cmd/aggregator

# terminal 3 (optional, consumer lag metric)
KAFKA_BOOTSTRAP=localhost:29092 METRICS_ADDR=:9103 go run ./cmd/lag-exporter
```

Go 1.27+ is needed to build the module (the Kubernetes client libraries bump the `go` directive). Use `localhost:6380` for Redis on the host (6380 is the host mapping of the Compose Redis).

## Tool service + MCP server (Day 3)

The agent's tools use a separate control path:

```
LangGraph agent -> MCP client -> FastMCP server (:18065/mcp)
               -> gRPC -> Go tool-service (:50051) -> Prometheus / Kubernetes API (read-only)
```

Start it after the kind stack from the previous section and the Compose stack
are running:

```bash
# 1) Prometheus inside kind -> host port 19090 (9090 is used by another local stack)
kubectl -n monitoring port-forward svc/monitoring-kube-prometheus-prometheus 19090:9090

# 2) Go gRPC tool-service on the host
K8S_CONTEXT=kind-aiops PROMETHEUS_URL=http://127.0.0.1:19090 \
ALLOWED_NAMESPACES=faults TOOL_API_KEY=local-dev-key \
go run ./cmd/tool-service

# 3) Python FastMCP server (installs the package and its dependencies)
python -m pip install -e python
TOOL_SERVICE_ADDR=127.0.0.1:50051 TOOL_API_KEY=local-dev-key \
MCP_HOST=127.0.0.1 MCP_PORT=18065 NO_PROXY=127.0.0.1,localhost \
python -m edap.mcp_server
```

On Windows PowerShell set the same variables with `$env:NAME='value'` and run
`.venv\Scripts\python -m edap.mcp_server`. `NO_PROXY=127.0.0.1,localhost` is
needed when a Windows system proxy would otherwise route localhost through
Privoxy. Port 18065 is the default because 8765 was occupied on the development
machine.

Exposed MCP tools: `query_metrics` (PromQL), `k8s_describe`, `k8s_logs`,
`k8s_events`, `search_runbook` (local RAG), `calculate_capacity`. All except
runbook search go through gRPC; the tool-service logs one audit record per
call (method, code, latency, resource arguments); see
[docs/mcp-acceptance.md](docs/mcp-acceptance.md) for the live verification
results, version pins (FastMCP 3.x + mcp 1.x + adapters 0.3.x) and the
proxy/memory notes. Pyproject and a pinned `python/requirements.txt` are in
`python/`.

### Diagnosis agent + FastAPI (Day 3)

`python/src/edap/agent.py` is a LangGraph state machine:
`agent (LLM + MCP tools) -> tools -> agent ... -> finalize (structured Diagnosis)`.
Guardrails are described in [docs/agent-progress.md](docs/agent-progress.md):
allowlisted tools, a step budget, truncated tool results, forced approval on
proposed actions, and schema validation requiring evidence for a diagnosis.

```bash
# With the tool-service and FastMCP server already running (see above):
export LLM_BASE_URL=https://api.deepseek.com/v1   # any OpenAI-compatible endpoint
export LLM_API_KEY=...
export LLM_MODEL=deepseek-chat
export NO_PROXY=127.0.0.1,18065,localhost
python -m edap.api        # default :18066
curl -sS http://127.0.0.1:18066/healthz
# body: {"incident": <scripts/examples/incident-pod-pending.json>}
curl -sS -X POST http://127.0.0.1:18066/diagnose \
  -H 'Content-Type: application/json' --data-binary @request.json
```

Instead of exporting variables, copy [.env.example](.env.example) to `.env`
(gitignored) and fill in `LLM_API_KEY`, `LLM_MODEL` and `LLM_BASE_URL`. Python
entry points load the repo-root `.env` automatically; the Go services do not
read `.env`.

A real incident from the kind fault chain is checked in at
`scripts/examples/incident-pod-pending.json`. The agent's final output is a
Pydantic-validated `Diagnosis` (status, root cause, confidence, severity,
evidence, suggestion, proposed actions, approval flag); evidence cites either a
tool query/resource or a runbook `file#section`.

To run the event-driven consumer instead of the HTTP API (group `agent`,
manual offset commit, deterministic `action_id`; message contract in
[schemas/action.json](schemas/action.json)):

```bash
export KAFKA_BOOTSTRAP=localhost:29092
python -m edap.consumer
```

The consumer commits only after the action is produced; agent failures re-seek
and retry, and poison incidents are logged and skipped. Downstream, the Go
executor in [docs/executor.md](docs/executor.md) consumes `actions`; actions
stay `pending_approval` until an operator calls
`POST /actions/{action_id}/approve` (or `reject`), and execution is simulated
and audited in Postgres. **Live verification:**
with DeepSeek `deepseek-chat` (prompt version `2026-12-18.2`) the agent
diagnosed the real `pending-selector` incident correctly with and without RAG,
citing `runbooks/kubernetes/pod-pending.md#Variant B: nodeSelector / taint
mismatch`; the consumer then read a real `pvc_pending` incident and produced a
real action to Kafka in 9.9s. Details: [docs/agent-progress.md](docs/agent-progress.md).
The Python suite is **48 passed** (24 unit + 24 live integration).

### Runbook RAG (Day 4)

RAG is the agent's fourth tool and runs inside the FastMCP server;
`search_runbook` searches a local **Chroma** index built from real repository
Markdown (10 runbooks + the vLLM benchmark report + architecture doc; 121
chunks). Embeddings use Chroma's bundled **ONNX all-MiniLM-L6-v2** (no API
key). Markdown headings define chunks (800 chars / 120 overlap), and every
result carries `source`, `section`, `score` and a `file#section` citation.

```bash
python -m edap.rag.ingest          # rebuild the index (.edap/ is gitignored)
```

The MCP server exposes six tools now: `query_metrics`, `k8s_describe`,
`k8s_logs`, `k8s_events`, `search_runbook`, `calculate_capacity`. Design,
corpus details, retrieval evidence and remaining RAGAS/top-k work:
[docs/rag.md](docs/rag.md).

### HTTP 5xx fault service (Day 4)

`cmd/fault-http` is a real fault-injection service (`:9105`) with `timeout`
(504, no retries) and `retry_storm` (500, 4 backend attempts/request, 3 retries)
modes, plus `/metrics` for `edap_http_requests_total`,
`edap_http_request_duration_seconds` and `edap_http_upstream_retries_total`.
`KubeHTTP5xxFault` fired on real 5xx traffic and the gateway accepted a real
`http_5xx` event; the aggregator emitted an `http_5xx` incident.

```bash
docker compose -f deploy/compose.yml up -d fault-http
curl -sS -X POST 'http://127.0.0.1:9105/admin/mode?mode=timeout'   # or retry_storm / ok
python scripts/http_load.py --rate 10 --duration 45
```

Acceptance evidence: [docs/http-5xx-acceptance.md](docs/http-5xx-acceptance.md).
The scenario matrix (16 scenarios + 4 negatives) and real fault-verification
status are in [docs/fault-matrix.md](docs/fault-matrix.md) and
[scenarios/scenarios.yaml](scenarios/scenarios.yaml).

## Reliability semantics

| Concern | Implementation |
|---|---|
| Delivery | Kafka consumer group `aggregator`, manual `CommitMessages` only after the record is settled |
| Idempotency | `event_id` is deterministic from Alertmanager `(fingerprint, startsAt, status)`. Aggregator checks `<prefix>:processed:<event_id>` in Redis (TTL 24h default); a redelivery is acknowledged and skipped |
| Aggregation | `<prefix>:window:<fingerprint>:<window_start_unix>`; only the first event per fingerprint per 5-minute tumbling window produces an incident; later events are suppressed and marked processed |
| Downstream dedupe | `incident_id` is deterministic on `(fingerprint, window_start)`; if the aggregator crashes after producing but before writing its markers, the redelivery emits the same `incident_id`, so the agent can upsert |
| Retries | Up to `RETRY_MAX_ATTEMPTS` (default 3) with exponential backoff from `RETRY_BASE_BACKOFF` (default 200ms); state markers are written only after the side effect, so failures do not lose events |
| Dead letter | Invalid JSON/schema go to `dead_letter` with `attempts: 0`; exhausted retries go with `attempts: N`. A failed DLQ write returns an error, the offset is not committed and the consumer retries |
| Offset safety | A poison record produces its DLQ message first, then commits; if the process dies in between, the record is redelivered and dead-lettered again (at-least-once, no loss) |
| Partitions | Message key is the event fingerprint, so events for the same fingerprint keep their order on one partition |
| Aggregation off | `AGGREGATION_WINDOW=0` turns off window suppression (one incident per event) for the eval's "aggregation off" arm; idempotency stays on |

This is **at-least-once + idempotent consumers**, not exactly-once: a crash between the Kafka produce and the Redis marker can produce the same incident twice with the same `incident_id`. Downstream must key on `incident_id`. This is the trade-off discussed in the plan (manual offsets + deterministic keys instead of Kafka transactions).

Operational notes:

- **Alertmanager only retries 5xx.** A syntactically invalid webhook (400) or a notification larger than the gateway's 1 MiB body limit (413) is rejected and not retried by Alertmanager; Alertmanager logs the failed notification. Monitor `edap_gateway_webhook_requests_total{result="bad_request"}` and `edap_gateway_alerts_ignored_total`. Resolved alerts and alerts missing `startsAt` are intentionally counted as ignored (no event is produced, because a wall-clock fallback would break deterministic ids).
- **One active aggregator replica is assumed.** The manual-commit/rebalance path was tested for a single consumer stopping and restarting (no loss). Horizontal scaling needs a rebalance-aware consumer or Kafka transactions before the offset-fencing caveats can be considered solved; downstream `incident_id` dedupe still limits duplicate effects.
- **Permanent produce failures** (for example a record that is too large for the broker) are retried as if transient until attempts are exhausted; a DLQ record that cannot be produced keeps the consumer on that partition without committing. Watch `edap_aggregator_dead_letters_total`, `edap_aggregator_retries_total` and consumer lag for this wedge.

## Configuration

Gateway environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `localhost:29092` | Comma-separated broker list |
| `RAW_TOPIC` | `raw_events` | Destination topic |
| `HTTP_ADDR` | `:18000` | Webhook + `/healthz` listener |
| `METRICS_ADDR` | `:9101` | Prometheus metrics listener |

Aggregator environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `localhost:29092` | Comma-separated broker list |
| `RAW_TOPIC` | `raw_events` | Source topic |
| `INCIDENTS_TOPIC` | `incidents` | Output topic |
| `DLQ_TOPIC` | `dead_letter` | Dead-letter topic |
| `GROUP_ID` | `aggregator` | Kafka consumer group |
| `REDIS_ADDR` | `localhost:6379` | Redis address (Compose sets `redis:6379`; host runs use `localhost:6380`) |
| `REDIS_PREFIX` | `edap` | Key prefix |
| `AGGREGATION_WINDOW` | `300` | Window seconds; `0` disables aggregation |
| `IDEMPOTENCY_TTL` | `24h` | Processed-marker TTL |
| `RETRY_MAX_ATTEMPTS` | `3` | Attempts before dead-lettering |
| `RETRY_BASE_BACKOFF` | `200ms` | First backoff; doubles per retry |
| `METRICS_ADDR` | `:9102` | Prometheus metrics listener |
| `RETRY_DELAY` | `1s` | Delay before re-fetching/re-handling a record whose settlement (e.g. DLQ publish) failed |

Lag-exporter environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `localhost:29092` | Broker list |
| `GROUP_ID` | `aggregator` | Consumer group whose lag is exported |
| `METRICS_ADDR` | `:9103` | Prometheus metrics listener |
| `LAG_POLL_INTERVAL` | `15s` | Lag poll interval |

Python agent / MCP / RAG environment variables (see
[.env.example](.env.example); Python entry points load a repo-root `.env`
automatically):

| Variable | Default | Meaning |
|---|---|---|
| `LLM_API_KEY` | — | OpenAI-compatible API key (DeepSeek etc.); never commit it |
| `LLM_MODEL` | — | Model name, e.g. `deepseek-chat` |
| `LLM_BASE_URL` | OpenAI default | Compatible endpoint, e.g. `https://api.deepseek.com/v1` |
| `LLM_TEMPERATURE` | `0` | Sampling temperature |
| `LLM_TIMEOUT_SECONDS` | `120` | Per-call timeout |
| `TOOL_SERVICE_ADDR` | `127.0.0.1:50051` | Go gRPC tool-service address |
| `TOOL_API_KEY` | — | Shared key for the tool-service `x-api-key` interceptor |
| `MCP_HOST` / `MCP_PORT` | `0.0.0.0` / `18065` | FastMCP bind (18065 because 8765 is often taken) |
| `MCP_URL` | `http://127.0.0.1:18065/mcp` | MCP endpoint used by the agent |
| `AGENT_GUARDRAILS` | `true` | Enable allowlist/approval guardrails |
| `AGENT_RAG_ENABLED` | `true` | Bind `search_runbook` (false = RAG-off evaluation arm) |
| `AGENT_MAX_STEPS` | `6` | Agent turn budget |
| `AGENT_ALLOWED_TOOLS` | six tools above | Tool allowlist |
| `KAFKA_BOOTSTRAP` | `localhost:29092` | Broker list for host-run agent consumer |
| `INCIDENTS_TOPIC` / `ACTIONS_TOPIC` | `incidents` / `actions` | Consumer input / output |
| `AGENT_GROUP_ID` | `agent` | Consumer group for the Python agent |
| `AGENT_API_HOST` / `AGENT_API_PORT` | `127.0.0.1` / `18066` | FastAPI bind |
| `RAG_VECTOR_STORE` | `chroma` | Vector store backend (Qdrant is Tier 2) |
| `RAG_PERSIST_DIR` | `.edap/rag/chroma` | Local Chroma directory |
| `RAG_COLLECTION` | `edap_runbooks` | Collection name |
| `RAG_CORPUS_PATHS` | `runbooks,reports,docs/architecture.md` | Markdown corpus roots |
| `RAG_TOP_K` / `RAG_AUTO_INGEST` | `5` / `true` | Retrieval defaults |

Executor environment variables (see [docs/executor.md](docs/executor.md)):

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `localhost:29092` | Broker list |
| `ACTIONS_TOPIC` | `actions` | Source topic |
| `GROUP_ID` | `executor` | Consumer group |
| `POSTGRES_DSN` | — | e.g. `postgres://edap:edap@localhost:5433/edap?sslmode=disable` |
| `HTTP_ADDR` / `METRICS_ADDR` | `:18070` / `:9106` | Approval API / Prometheus metrics |
| `EXECUTOR_AUTO_APPROVE` | `false` | Documented evaluation mode: simulate approval+execution automatically |
| `EXECUTOR_RETRY_MAX_ATTEMPTS` / `EXECUTOR_RETRY_BACKOFF` | `3` / `200ms` | Bounded retry before DLQ |

`NO_PROXY=127.0.0.1,localhost` is required on machines whose Windows system
proxy would otherwise route localhost through Privoxy; it is in `.env.example`.
For DeepSeek, set `LLM_BASE_URL=https://api.deepseek.com/v1`,
`LLM_MODEL=deepseek-chat` and a key in the gitignored `.env`.

## Metrics

Gateway (`:9101`):

| Metric | Labels | Meaning |
|---|---|---|
| `edap_gateway_webhook_requests_total` | `result` | `accepted`, `bad_request`, `produce_error`, `internal_error` |
| `edap_gateway_events_produced_total` | `type` | Events written to `raw_events` |
| `edap_gateway_produce_errors_total` | `type` | Failed writes |
| `edap_gateway_alerts_ignored_total` | — | Resolved/malformed alerts |

Aggregator (`:9102`):

| Metric | Labels | Meaning |
|---|---|---|
| `edap_aggregator_events_processed_total` | `outcome` | `processed`, `duplicate`, `suppressed` |
| `edap_aggregator_incidents_produced_total` | — | Incidents written |
| `edap_aggregator_retries_total` | — | Retry attempts actually started (after backoff) |
| `edap_aggregator_dead_letters_total` | — | Records written to `dead_letter` |
| `edap_aggregator_process_duration_seconds` | `outcome` | Processing latency histogram; `outcome="error"` for failed attempts |

Lag exporter (`:9103`):

| Metric | Labels | Meaning |
|---|---|---|
| `edap_consumer_lag` | `group`, `topic`, `partition` | High watermark minus committed offset |
| `edap_aggregator_lag_poll_errors_total` | — | Failed lag polls |

### Grafana (six metric boards + tracing board)

Six metric dashboards are provisioned from `deploy/grafana/dashboards/*.json`
through ConfigMaps watched by the Grafana sidecar; the Tempo tracing dashboard
and Loki datasource are provisioned the same way alongside the Tempo/Loki
datasources:

```bash
kubectl apply -f deploy/grafana/edap-pipeline-dashboard.yaml \
  -f deploy/grafana/edap-kafka-consumer-dashboard.yaml \
  -f deploy/grafana/edap-http-health-dashboard.yaml \
  -f deploy/grafana/edap-vllm-serving-dashboard.yaml \
  -f deploy/grafana/edap-kafka-runtime-dashboard.yaml \
  -f deploy/grafana/edap-slo-dashboard.yaml \
  -f deploy/grafana/edap-tracing-dashboard.yaml \
  -f deploy/grafana/tempo-datasource.yaml \
  -f deploy/grafana/loki-datasource.yaml
kubectl -n monitoring port-forward svc/monitoring-grafana 3000:80
# open http://localhost:3000, login admin / aiops (local Helm values)
```

| Board | UID | State |
|---|---|---|
| EDAP - Event Pipeline (overview) | `edap-pipeline` | live gateway/aggregator/incident/lag data |
| EDAP - Kafka & Consumer Lag | `edap-kafka-consumer` | live lag/rates/outcomes; broker/JMX row now covered by the Tier 3 Kafka Runtime board |
| EDAP - HTTP 5xx & API Health | `edap-http-health` | live during the real 5xx retry-storm load; tool-service scrape is now up (`:9104`) |
| EDAP - vLLM Serving | `edap-vllm-serving` | live since 2026-12-19: TTFT, queueing, KV cache, tokens from real vLLM (`:18080`) |
| EDAP - Kafka Runtime (Tier 3) | `edap-kafka-runtime` | live kafka-exporter broker/topic/consumer-group metrics and KEDA `aggregator-k8s` lag |
| EDAP - SLO & Error Budget (P1) | `edap-slo` | 6 SLOs, 66 recording + 12 burn rules; 39 panels, 78/78 queries with data ([docs/slo.md](docs/slo.md)) |
| EDAP - Tracing (Tier 2, Tempo) | `edap-tracing` | Tempo TraceQL table + verified trace ids; one 17-span trace across 4 services ([docs/otel.md](docs/otel.md)) |

The screenshot at the top of this README is the extended Event Pipeline board,
captured from live data with `scripts/screenshot_boards.py`; all six metric
captures and every PromQL query are in [docs/grafana.md](docs/grafana.md), and
the tracing/Loki dashboard/datasource evidence is in [docs/otel.md](docs/otel.md)
and [docs/logs.md](docs/logs.md). The queries filter by
`instance="host.docker.internal:9101|9102|9103|9105"` because the Go services
expose the shared metric registry.

## Real Kubernetes alert path (verified on kind)

The chain was verified end-to-end on 2026-12-18: real `faults/` manifests ->
kube-state-metrics -> Prometheus alert rules -> Alertmanager -> gateway -> Kafka
-> aggregator -> `incidents`. Verified fault classes now include `pod_pending`
(CPU + selector), `crashloop_backoff` (dependency variant), `oom_killed` (two
OOM-kill variants), `image_pull_backoff` (bad tag + unreachable registry),
`pvc_pending` (missing StorageClass + unsupported access mode) and `http_5xx`
(retry-storm). Early verification details and caveats:
[docs/kind-acceptance.md](docs/kind-acceptance.md); current matrix and
alert-rule fixes: [docs/fault-matrix.md](docs/fault-matrix.md).

Install the Kubernetes side in this order:

```bash
kind create cluster --name aiops --config deploy/kind-config.yaml
kubectl cluster-info --context kind-aiops

helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo update
helm install monitoring prometheus-community/kube-prometheus-stack \
  --namespace monitoring --create-namespace \
  -f deploy/helm/kube-prometheus-stack-values.yaml

kubectl apply -f alerts/k8s-fault-rules.yaml
kubectl apply -f faults/namespace.yaml
kubectl apply -f faults/01-pending-cpu.yaml
```

> **Local image note:** `deploy/helm/kube-prometheus-stack-values.yaml` pins the
> monitoring images to Docker Hub versions (`prom/prometheus:v3.15.1`,
> `prom/alertmanager:v0.35.1`, `grafana/grafana:latest`) because `quay.io` image
> pulls stalled in this environment. Prometheus/Alertmanager need version tags
> (the operator parses the tag). On a normal network, remove those three `image:`
> overrides to use the chart defaults. See
> [docs/kind-acceptance.md](docs/kind-acceptance.md) for the image-loading
> workaround (`kind load` multi-platform digest issue).

The Helm values configure Alertmanager to POST to `http://host.docker.internal:18000/webhook` (the gateway, either in Compose or on the host). They also add a Prometheus scrape job for `host.docker.internal:9101` (gateway), `:9102` (aggregator) and `:9103` (lag exporter) so `edap_consumer_lag` feeds the consumer-lag alert rule even while the aggregator is stopped. Name resolution has been verified with the jobs below (`host.docker.internal` resolves from the kind pods on Docker Desktop). If your environment differs, check with:

```bash
kubectl run curl-test --rm -it --image=curlimages/curl -- \
  curl -sS -m 3 http://host.docker.internal:18000/healthz
```

Fault classes currently in the repository:

| File | Expected state | Main evidence |
|---|---|---|
| `faults/01-pending-cpu.yaml` | Pod Pending | `Insufficient cpu` |
| `faults/02-pending-selector.yaml` | Pod Pending | `node selector` / `node affinity` |
| `faults/03-crashloop-bad-command.yaml` | CrashLoopBackOff | `Back-off restarting failed container` |
| `faults/04-oomkilled.yaml` | OOMKilled | `OOMKilled` / exit code 137 |
| `faults/05-imagepull-bad-tag.yaml` | ImagePullBackOff | `ImagePullBackOff` / failed to pull image |
| `faults/06-pvc-pending.yaml` | PVC + Pod Pending | `storageclass` / `no persistent volumes available` |

Alert rules in `alerts/k8s-fault-rules.yaml`: Pod Pending, CrashLoopBackOff, ImagePullBackOff, OOMKilled, PVC Pending, and Kafka consumer lag (`KubeKafkaConsumerLagFault`, fires when the lag exporter's `edap_consumer_lag{group="aggregator",topic="raw_events"}` sum exceeds 100 for 30s).

Trigger the consumer lag alert: stop the aggregator (`docker compose -f deploy/compose.yml stop aggregator`), publish more than 100 raw events (for example by posting the webhook example repeatedly), wait for the alert's `for: 30s`. The lag exporter is a separate container, so it keeps reporting the growing lag while the aggregator is down. Then start the aggregator again and confirm the backlog drains without loss.

Not yet in the repo (planned for later days): CrashLoop dependency variant, OOM memory-growth variant, image registry auth variant, TTFT degradation, 5xx/retry storm, and the second-scenario `capacity_plan`.

## Kafka listener map

| Listener | Address | Used by |
|---|---|---|
| `EXTERNAL` | `localhost:29092` | Go gateway/aggregator running on the host |
| `PLAINTEXT` (internal) | `kafka:9092` | Go services inside the Compose network |
| `CONTROLLER` | `kafka:9093` | KRaft controller |

## Tests

```bash
go test ./...
go vet ./...
```

Unit tests cover:

- `internal/model`: Alertmanager normalization, deterministic event IDs, schema validation, incident windowing/ID determinism, dead-letter payload preservation.
- `internal/aggregate`: processed/duplicate/suppressed outcomes, window boundaries, aggregation off, retry then success, retry exhaustion -> DLQ, poison -> DLQ, DLQ publish failure -> no commit, marker failure, cancelled context.
- `internal/store`: Redis marker semantics with miniredis (TTL expiry, independent fingerprints/windows).
- `internal/gateway`: accepted/ignored counts, deterministic IDs across deliveries, 400/405/413/503, partial-produce failure and retry, no-firing-alerts response.
- `cmd/aggregator`: the manual-commit consume loop with a fake Kafka reader — handle retry before commit, commit retry without re-handling, no commit while processing keeps failing, cancellation.

Integration verification is recorded in [docs/day2-acceptance.md](docs/day2-acceptance.md).

Python tests:

```bash
cd python
..\.venv\Scripts\python -m pytest tests -q
# live checks (needs tool-service, MCP server, RAG index, Prometheus):
# EDAP_RUN_INTEGRATION=1 EDAP_RUN_RAG_INTEGRATION=1 NO_PROXY=127.0.0.1,localhost ...
```

Current result: **48 passed** (24 unit + 24 live integration: tool-service gRPC
client, MCP tools incl. runbook search, 17 RAG retrieval queries, agent graph
and guardrails, FastAPI, consumer/action builder). `ruff check python` is clean.
Go tests: `go test ./...` (all packages, including `internal/faulthttp`,
`internal/executor`, `internal/audit`); 80 executor tests pass, 11 of them
against real Compose Postgres (`EXECUTOR_TEST_POSTGRES_DSN=... go test
./internal/executor -run TestPostgres`).

Evaluation and capacity checks (real cluster/services/LLM; not part of unit tests):

```powershell
# 192-task live evaluation (16 scenarios x 3 rounds x 4 arms)
.venv\Scripts\python -m eval.live_eval --rounds 3 --concurrency 6
.venv\Scripts\python -m eval.score
.venv\Scripts\python -m eval.negatives
.venv\Scripts\python -m eval.capacity_plan
```

Final result (2026-12-19): 192 tasks, 384 diagnoses, 2,379 LLM calls; RAG-on
100% root-cause, RAG-off 95.8%/97.9%; citation 100% vs 0%; tool exact 81.2% vs
0%; aggregation-on cut LLM calls by 66%; 4/4 negatives showed expected
behaviour; capacity plan: 3 replicas (KV-bound), all 6 checks pass. Details:
[docs/eval-results.md](docs/eval-results.md), [docs/capacity-plan.md](docs/capacity-plan.md).

## Troubleshooting

- **`bind: An attempt was made to access a socket in a way forbidden by its access permissions` on port 9000**: Windows reserves dynamic port ranges for Hyper-V/WSL. Check with `netsh interface ipv4 show excludedportrange protocol=tcp`; this project uses 18000 for the gateway. If you change it, update `deploy/helm/kube-prometheus-stack-values.yaml` and `deploy/compose.yml` too.
- **Docker build fails downloading Go modules from `proxy.golang.org`**: the Dockerfile's `GOPROXY` build arg defaults to `https://goproxy.cn|https://proxy.golang.org|direct` (pipe separators make Go fall back on any error; commas fall back only on 404/410). Override it if your network differs, e.g. `docker compose -f deploy/compose.yml build --build-arg GOPROXY=https://proxy.golang.org,direct gateway`. If a build fails, rebuild `gateway` and `aggregator` one at a time (BuildKit occasionally dropped the status stream when building both in parallel in this environment).
- **Redis port conflict on 6379**: the Compose Redis is published on host port 6380. For host-run services use `REDIS_ADDR=localhost:6380`; inside Compose the address is `redis:6379`.
- **Alertmanager cannot reach the gateway**: `host.docker.internal` must resolve from the Alertmanager pod (and from Prometheus for the metrics scrape). Verify with the `kubectl run curl-test` command above. If it does not resolve, add an `extraHosts` entry to the kind nodes (mapping `host.docker.internal` to the host gateway IP) or use the host's LAN IP in the Helm values. The gateway must listen on `0.0.0.0`; it does by default.
- **An alert does not fire immediately**: the rules use `for: 0s`, but Prometheus still needs one scrape/evaluation interval (15s with the Helm values). Check `kubectl -n monitoring logs` and the Prometheus Rules page.
- **Kafka starts but produce times out**: check `KAFKA_ADVERTISED_LISTENERS`; host clients need `localhost:29092`, Compose clients need `kafka:9092`.
- **Empty `incidents` topic after posting**: check the gateway response (503 means the broker write failed), then `docker compose -f deploy/compose.yml logs gateway aggregator`. Duplicate posts intentionally produce no new incident; send a different pod name/fingerprint, or reset with `docker compose -f deploy/compose.yml down -v`.
- **Demo replays old sample alerts as duplicates after a reset**: the Redis markers survive `down` if the volume is kept. Run `docker compose -f deploy/compose.yml down -v` before a clean demo; `down` alone preserves Kafka data and markers consistently.
- **Metrics for consumer lag are missing in Prometheus**: confirm the `edap-go-services` scrape targets are up (`host.docker.internal:9101` gateway, `:9102` aggregator, `:9103` lag exporter). `edap_consumer_lag` is served by the lag-exporter, not by the aggregator; the consumer-lag alert is therefore still evaluated while the aggregator is stopped.
- **Memory pressure**: close other Docker workloads; kind + kube-prometheus-stack + Kafka can use 8-10 GB. Do not run vLLM at the same time during the first setup.

## Project layout

```
event-driven-agent/
├── cmd/
│   ├── gateway/              Alertmanager webhook -> raw_events
│   ├── aggregator/           raw_events -> incidents / dead_letter
│   ├── tool-service/         Go gRPC read-only Prometheus/K8s/capacity tool server
│   ├── executor/             actions -> approval state machine -> simulated execution + audit
│   ├── fault-http/           HTTP 5xx fault-injection service (:9105)
│   └── lag-exporter/         consumer-group lag metrics (separate from the consumer)
├── internal/
│   ├── aggregate/            idempotency, window, retry, DLQ processor
│   ├── broker/               kafka-go producer/reader wrappers
│   ├── config/               environment helpers
│   ├── audit/                audit event vocabulary/record shape
│   ├── executor/             state machine, Postgres store, Kafka processor, HTTP approval API
│   ├── faulthttp/            timeout/retry-storm handlers + HTTP metrics
│   ├── gateway/              webhook HTTP handler
│   ├── lag/                  consumer lag poller (kadm)
│   ├── metrics/              Prometheus registry and metrics
│   ├── model/                event/incident/dead-letter contracts + Alertmanager parsing
│   ├── toolservice/          gRPC tool implementation (prometheus, k8s, capacity, interceptors)
│   └── store/                Redis idempotency/window markers
├── proto/edap/tools/v1/      gRPC/Protobuf contract for the Python MCP server
├── gen/go/                   generated Go gRPC stubs
├── python/                   FastMCP tool server + RAG, gRPC client, LangGraph agent, FastAPI, Kafka consumer
├── runbooks/                 real Markdown runbooks (K8s, Kafka, vLLM, operations) indexed by RAG
├── reports/vllm/             real RTX 5070 Ti / Qwen2.5-1.5B benchmark report
├── scenarios/                16 fault scenarios + 4 negatives (scenarios.yaml)
├── schemas/                  action, event, incident, dead-letter JSON Schemas
├── alerts/                   PrometheusRule manifests (including the 5xx rule)
├── deploy/                   Compose, Dockerfile, Helm values, Postgres migrations, kind config, Grafana
├── docs/                     architecture, roadmap, RAG, executor, acceptance records, images
├── faults/                   real Kubernetes fault manifests (10 variants + namespace)
└── scripts/                  load/screenshot/diagram helpers, webhook sink, incident examples
```

## Non-goals (for this sprint)

- No multi-tenant/multi-team platform claims yet.
- No Hadoop and no Flink in the core path; Flink is an unscheduled Tier 4 candidate.
- No production write actions (only approval-gated simulated execution).
- No large frontend; a small Streamlit approval console is an unscheduled Tier 4 candidate.
- No fake tool data in the final demo/evaluation; unit tests may use stubs.
