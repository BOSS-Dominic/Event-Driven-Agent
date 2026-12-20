# Roadmap — EDAP Full-Stack+

Status as of 2026-12-18. The core event chain is implemented and verified; the
rest of the plan expands the stack without weakening the reliability/evaluation
story.

## Principles

- No mock data in the demo/eval path; any addition must be demonstrable and testable.
- Core delivery is frozen on **2026-12-24**. New technology must not displace the
  16 scenarios × 3 rounds × 4 arms = **192 evaluations**.
- Tier 2 additions land alongside the core days (complete by 2026-12-27).
- **Tier 3 (committed, 2026-12-28–29):** Helm + KEDA and Kafka runtime monitoring.
  The gRPC tool service is part of the core tool layer, so tools are not built twice.
- Tier 4 candidates are documented but not scheduled; they are considered only after
  core, Tier 2 and Tier 3 are accepted.
- Out of scope throughout: Hadoop, multi-tenant SaaS, production write actions,
  a large frontend. (A small Streamlit approval console is a Tier 4 candidate.)

## Tier 0 — done (2026-12-18)

- [x] Go gateway: Alertmanager webhook → normalized events → Kafka `raw_events`.
- [x] Go aggregator: manual offset commit, Redis idempotency, 5-minute window
      suppression, retries, dead-lettering, incidents.
- [x] Go lag exporter: consumer-group lag independent of the aggregator.
- [x] Kafka KRaft + Redis + topic bootstrap + Go services in Docker Compose.
- [x] Prometheus metrics, unit tests, real Kafka/Redis integration verification.
- [x] K8s manifests, 6 fault manifests, alert rules, Helm values for
      kube-prometheus-stack.
- [x] Real kind alert chain verified 2026-12-18: pod_pending (two variants),
      pvc_pending and image_pull_backoff faults -> Alertmanager -> gateway ->
      incidents ([docs/kind-acceptance.md](kind-acceptance.md)).
- [x] Grafana "EDAP - Event Pipeline" preview dashboard provisioned from a
      ConfigMap and captured from live data.
- [x] Go gRPC tool service code + unit tests (Prometheus/K8s read-only/capacity,
      auth, allowlist, rate limit, audit); live MCP wiring verified 2026-12-18.
- [x] Python FastMCP tool server + Python gRPC client (live-verified).
- [x] LangGraph agent graph + FastAPI /diagnose with MCP tools, structured
      Diagnosis, guardrails; unit-tested with a fake LLM.
- [x] Live DeepSeek `deepseek-chat` (prompt `2026-12-18.2`) runs on real kind
      incidents, with and without RAG; live consumer produced a real action
      ([docs/agent-progress.md](agent-progress.md)).
- [x] Runbook RAG: Chroma + ONNX all-MiniLM-L6-v2 over 10 real runbooks,
      benchmark report and architecture doc (121 chunks); 20 retrieval tests;
      `search_runbook` MCP tool with `file#section` citations ([docs/rag.md](rag.md)).
- [x] HTTP 5xx fault service and `KubeHTTP5xxFault`; real 504/500 load, retry
      evidence and an `http_5xx` incident ([docs/http-5xx-acceptance.md](http-5xx-acceptance.md)).
- [x] 16-scenario matrix + 4 negatives ([scenarios/scenarios.yaml](../scenarios/scenarios.yaml));
      5 new fault variants; real verification for 6 of 8 classes and alert-rule
      fixes ([docs/fault-matrix.md](fault-matrix.md)).

## Core — Day 3–8 (freeze 2026-12-24)

- [x] Verify kind + kube-prometheus-stack + real fault → Alertmanager → gateway
      (2026-12-18; see [docs/kind-acceptance.md](kind-acceptance.md)).
- [x] Diagnosis agent + FastAPI (`/healthz`, `/diagnose`): LangGraph loop over
      MCP tools, structured `Diagnosis`, guardrails
      ([docs/agent-progress.md](agent-progress.md)).
- [x] Kafka `incidents` consumer + deterministic `actions` writer (manual commits,
      retry/re-seek, poison skip; Kafka plumbing smoke-tested with a scripted
      agent; live LLM path pending).
- [x] `actions` message contract in [schemas/action.json](../schemas/action.json).
- [x] Live LLM verification with a real API model: DeepSeek `deepseek-chat`,
      prompt `2026-12-18.2`; real `pod_pending` and `pvc_pending` incidents,
      RAG citations, approval-required actions; consumer→actions verified live.
- [x] Go gRPC tool service code: Prometheus query, K8s read-only
      describe/events/logs, capacity calculator, read-only allowlist, timeouts,
      rate limits and audit (implemented + unit-tested).
- [x] Python FastMCP server exposes `query_metrics`, `k8s_describe`,
      `k8s_logs`, `k8s_events` and `calculate_capacity` and calls the gRPC tool
      service (live-verified 2026-12-18; [docs/mcp-acceptance.md](mcp-acceptance.md)).
- [x] Add the RAG search tool (Chroma) to the FastMCP server.
- [x] Agent guardrails: read-only tools only, tool allowlist, step budget,
      tool-result truncation, approval forcing, evidence-required schema.
      `AGENT_RAG_ENABLED=false` provides the RAG-off evaluation arm;
      `AGENT_GUARDRAILS=false` remains available for a guardrail-off check.
- [x] RAG over real runbooks / benchmark report / architecture docs; citations
      required; live agent cites `runbooks/...#section`.
- [x] RAG on/off × aggregation on/off 192-task evaluation (16 scenarios × 3
      rounds × 4 arms, live per-scenario; [docs/eval-results.md](eval-results.md)).
      RAG-on 100% root-cause, RAG-off 95.8%/97.9%; citation 100% vs 0%; tool
      exact 81.2% vs 0%; 2,379 LLM calls; negatives: 4/4 expected behaviours.
      Remaining: top-k tuning (3/5/8) and RAGAS subset (Tier 2).
- [x] HTTP 5xx real fault service + alert rule (timeout and retry-storm
      variants; real 5xx load; `http_5xx` incident).
- [x] Second scenario `capacity_plan` ([docs/capacity-plan.md](capacity-plan.md)):
      real agent + `calculate_capacity` MCP/gRPC tool; KV-cache-bound answer
      3 replicas (throughput-only 1), current 1 below; cites benchmark/runbook;
      all 6 checks pass.
- [x] Go executor: approval state machine, simulated execution, idempotent
      actions, Postgres audit, HTTP approval/audit API ([docs/executor.md](executor.md));
      real action approved+executed, duplicate redelivery ignored; 80 tests incl.
      11 real-Postgres. Remaining: Compose executor image build (host binary verified).
- [x] vLLM `/metrics` + TTFT degradation scenarios ([docs/vllm-ttft.md](vllm-ttft.md)):
      vLLM 0.31.0 serving Qwen2.5-1.5B on :18080, Prometheus target up, observed
      `vllm:time_to_first_token_seconds_bucket`/`kv_cache_usage_perc`, real
      `VLLMTTFTDegradation` fires for ttft-01 (queueing) and ttft-02 (KV-cache
      pressure with unique long prompts); both captured/evaluated live.
      Note: vLLM was installed from pip in the CUDA worker image (official
      9 GB image pull was too slow); `--disable-log-stats` must be off for metrics.
- [x] All 8 fault classes, 16 ground-truth scenarios real-triggered and
      captured: pod_pending (2), crashloop (2), oom_killed (2), image_pull (2),
      pvc_pending (2), consumer-lag (2; slow at 1% CPU with 800 unique alerts,
      and consumer down), http_5xx (2; timeout/retry storm), TTFT (2; queueing /
      KV-cache pressure). Alert rules fixed for fast crashloops, PVC and lag;
      evidence: [docs/fault-matrix.md](fault-matrix.md), [docs/eval-results.md](eval-results.md).
- [x] 192-task live evaluation ([docs/eval-results.md](eval-results.md));
      negatives 4/4 live (unauthorized sample rerun against a live pod);
      384 diagnoses, 2,379 LLM calls.
- [x] Reliability suite + DLQ replay ([docs/reliability.md](reliability.md)):
      331/331 checks, 4 scenarios — 120-event mid-stream hard kill/restart
      (120/120 incidents, 0 lost, 0 duplicates, ~22 s recovery), duplicate
      delivery (processed 2 / duplicate 2 / suppressed 2), committed-offset
      replay (0 new incidents), poison→DLQ→`dlq-replay` (9 incidents over 3
      fingerprints × 3 windows, provenance/repairs verified); 18 Go tests.
- [x] Grafana 5-board set provisioned as code ([docs/grafana.md](grafana.md)):
      Event Pipeline, Kafka & Consumer Lag, HTTP 5xx & API Health, vLLM Serving
      (live since 12/19) and Kafka Runtime (Tier 3); all five live with real
      data and screenshots; tool-service (`:9104`), vLLM (`:18080`) and
      kafka-exporter (`:9308`) scraped.
- [x] README, architecture diagram, tested 90-second demo script
      ([docs/demo.md](demo.md), `scripts/demo_90s.ps1`), per-role resume bullets
      and interview script ([docs/resume.md](resume.md)). Video recording itself
      is a manual capture (no screen recorder installed in this environment).

## Tier 2 — extended additions (complete, 2026-12-19; target 2026-12-27)

- [x] Postgres 16 for executor audit/approval/action state (Compose `postgres`
      on host port 5433; in-memory store for unit tests); real Postgres integration
      tests pass. (SQLite fallback was not needed.)
- [x] Qdrant vector store, switchable with Chroma (`RAG_VECTOR_STORE=qdrant`):
      live Qdrant 1.15.5 (`edap-qdrant`, Compose), 214-point collection, 33/33
      top-5 citation parity with Chroma, Qdrant FastMCP path verified on
      `:18067`; Chroma remains the default. Top-k 3/5/8 tuning: source hit@k
      1.000 all, agent citation hit 0.938@3 → 1.000@5/8 → keep default 5
      ([docs/rag.md](rag.md), [docs/ragas.md](ragas.md), `eval/results/topk-*`).
- [x] RAGAS (real `ragas==0.4.4`, not a fallback) on 12 RAG-on E2 answers:
      faithfulness 0.8337, answer relevancy 0.6724, context precision 0.7274,
      context recall 0.9167 (replicate run in `-r2`); judge/embeddings/prompts
      versioned in `eval/results/ragas-2026-12-19*`, method + findings in
      [docs/ragas.md](ragas.md).
- [x] OpenTelemetry tracing across Go/Python, W3C traceparent in real Kafka
      record headers, Grafana Tempo 2.7.2 + tracing dashboard: one live
      **17-span trace across 4 services** (`edap-gateway → edap-aggregator →
      edap-consumer/agent + 9 tool spans → edap-executor`), known traceparent
      honored by gateway/executor/API, raw headers verified; no-op when OTLP
      endpoint unset ([docs/otel.md](otel.md), `eval/results/otel-evidence.json`).
- [x] Makefile one-command targets (`test`, `lint`, `build`, `up/down`, `eval`,
      `docs`, `tier3-*`) and GitHub Actions CI (`.github/workflows/ci.yml`:
      Go vet/test/build, Python ruff + unit tests, YAML/harness syntax).
- [x] k6 load test report ([docs/loadtest.md](loadtest.md)): k6 v1.8.3, 300
      events/30 s at 10 req/s, 300/300 HTTP 202, p95 18.9 ms, 0 lost events,
      6 incidents → 6 actions, duplicate action rate 0, aggregator lag 0 at peak;
      kind aggregator briefly paused to avoid dual-aggregator duplicates.
- [x] Platform self-observability ([docs/platform-observability.md](platform-observability.md)):
      6 PrometheusRule alerts (`platform-self`) all health=ok; `PlatformAggregatorDLQGrowth`
      and `PlatformLagExporterDown` fired and resolved live; 6 runbooks; routing
      intentionally left on Alertmanager `null` receiver (no gateway incidents).

## Tier 3 — prioritized additions (committed, 2026-12-28–29)

- [x] Helm chart deploying the Go/Python services into kind; KEDA scales the
      aggregator from Kafka lag (ScaledObject 0..3). Live drill 2026-12-19:
      0 replicas/lag 0 → 600 events → 3 replicas at t+11s → lag 0 → 1 → 0 at
      t+39s; kind pipeline verified (gateway/MCP/tool-service/agent/executor/
      Postgres; action dedupe); [docs/tier3.md](tier3.md).
- [x] Kafka runtime monitoring: kafka-exporter (Compose `:9308`) scraped by the
      existing Prometheus; 5 PrometheusRule alerts (KafkaExporterDown fired;
      KafkaConsumerGroupLagHigh fired with a 20,000-event burst and AM active);
      Grafana board `edap-kafka-runtime` (23 panels, real screenshot); runbook in
      [docs/tier3.md](tier3.md). Gaps: single-broker RF=1 means under-replicated/
      offline/no-broker rules cannot fire live; Tier3 alerts route to the null
      receiver so they do not create incidents (route intentionally unchanged).

(gRPC tool service is built in the core tool layer above, not here.)

## P0/P1 follow-up — post-freeze extension (2026-12-19–20; beyond the original schedule)

A bounded follow-up after the Tier 1–3 baseline, focused on production gaps and
interview differentiation. Plan/status: [p0-p1-plan.md](p0-p1-plan.md). Evidence:
remediation, memory/correlation, SLO/logs, security, cloud and MCP docs.

- [x] **P0-A real Kubernetes execution closed loop** ([remediation.md](remediation.md)):
      opt-in `EXECUTOR_BACKEND=kubernetes` for `patch_resources`/`scale_deployment`/
      `rollback_deployment`, OPA Rego allow/deny, post-action verification, approval
      UI + webhook notify, MTTR/rollback/verification metrics, least-privilege RBAC.
      Real LLM-emitted `patch_resources` on pending-cpu approved → patched (CPU 100→2)
      → verified Running (521 ms); 3 OPA denials without cluster change; scale + rollback
      verified; 109 executor tests. Default remains simulated; real backend was run as a
      host binary with admin kubeconfig (not helm-upgraded in-cluster).
- [x] **P0-B structured remediation + incident memory/feedback + correlation**
      ([memory.md](memory.md), [correlation.md](correlation.md)): prompt `2026-12-19.2`;
      case store + similar-case retrieval + executor-outcome feedback; small A/B (n=4)
      showed **no accuracy/latency lift** (both 4/4) — honest negative result; correlator
      groups by workload/window. Full live storm (2026-12-20, synthetic alert mix over
      a real crashloop fault): **6 alerts → 3 correlated** (storm A **3→1**, −66.7%),
      precision/recall 1.0, correlated agent root cause correct with `rollback_deployment`.
      Single-instance correlator; one storm run.
- [x] **P0/P1-C RAG productionization** ([rag.md](rag.md), [ragas.md](ragas.md)):
      live 291-chunk/22-source Chroma+Qdrant (measured snapshot 217); stale detection/reindex/rollback; hybrid
      BM25+dense (ties dense → dense default); 12 ONNX threads + cache (embedding
      478→18 ms; search cold 21 ms/warm 1.8 ms); citation validator + evidence gate +
      retrieval trace; real RAGAS n=24 (faithfulness 0.8237 n=21, recall 0.8333).
      Measured snapshot 217; RAGAS OOM citation gaps and judge variance documented.
- [x] **P1-D cloud-ready AWS package** ([cloud.md](cloud.md), static-validated only):
      Terraform VPC/EKS/MSK/RDS/ElastiCache/ECR/IAM/Secrets, ArgoCD app-of-apps +
      overlays, prod Helm values/PDB/NetworkPolicy/ExternalSecret, GHCR release workflow
      with SBOM/scan/sign. terraform fmt/validate, helm lint/template, kubeconform,
      kustomize, actionlint pass. Follow-up: ESO 2.15.0/KEDA 2.21.2/KPS 96.8.2 rendered
      with our values + kubeconform clean; multi-platform `.terraform.lock.hcl`;
      executor-real prod wiring (RBAC/policy/token secret) + `faults` namespace/AppProject.
      **Not run**: terraform plan/apply, ArgoCD sync, release workflow execution, live
      real-mode executor in the cluster; no demo workloads synced into `faults`.
- [x] **P1-E SLO/error budget + logs + paging** ([slo.md](slo.md), [logs.md](logs.md)):
      66 recording + 12 burn rules health=ok; 6 SLOs; `edap-slo` board 39 panels,
      78/78 queries with data; live `SLOAggregatorSettleHealthFastBurn`,
      `PlatformAggregatorDLQGrowth` and `KafkaExporterDown` pages to a local sink;
      Loki/Promtail shipping 11 containers; main *Fault→gateway chain preserved.
      Local-only paging (JSONL, no on-call/ack); 10/12 SLO alerts not fired live.
- [x] **P1-F security/robustness evaluation** ([security.md](security.md)):
      **38/38** passed — prompt injection 3/3, unauthorized actions 5/5, poisoned
      memory 2/2, LLM/MCP/tool-outage robustness 14/14, executor bearer auth 9/9 + 5/5.
      3 documented gaps (unauth local API/MCP surfaces, deps advisories, heuristic
      checks); re-baselined on prompt `2026-12-19.2` on 2026-12-20 (PI-2 live-action
      row still shows 19.1; API run 19.2).
- [x] **P1-G MCP hardening** ([mcp-hardening.md](mcp-hardening.md)): bearer auth
      (`MCP_AUTH_TOKEN`; unauthenticated `:18065` → 401, 16/16 raw checks), agent
      client header + per-call traceparent interceptor, 20 runbook resources + 2
      prompts (official `mcp` 1.30.0 + langchain adapter tested), trace through
      MCP→gRPC (15-span MCP trace; full `/diagnose` 61 spans; Go tool-service not
      instrumented), 68 new tests / 204 passed + 45 skipped. OAuth 2.1, token
      rotation, per-tool policy and TLS remain future work; shared `:18065` auth-on.
- [ ] Narrated 90-second demo recording (tested script + shot list ready).

Post-freeze caveats: the 192-task E2 evaluation was **not** rerun on prompt
`2026-12-19.2`; instead a **16-scenario × 1-round × RAG-on/agg-on smoke** on
`.2` diagnosed 16/16 correctly on 2026-12-20 (100% root cause/evidence/citation,
tool-exact 75%, mean recall 92.7%, 0 errors; [eval-results-p2.md](eval-results-p2.md)).
Memory/correlation/security used focused evaluations. Real K8s execution is
opt-in and host-run; cloud/ArgoCD remain static-validated; new P0/P1 features
are additive and do not change the official 16-scenario/192-task result.

## Tier 4 — future candidates (not scheduled)

Only after core, Tier 2 and Tier 3 are accepted; pick at most 1–2 based on target
roles, with a demo and verification for each. Not in the main path: Spring Cloud,
service mesh, a full Hadoop cluster, or a general chat UI.

| Direction | Candidate | Fit in this project | Best for |
|---|---|---|---|
| Durable workflows | Temporal | Human approval signals, timeouts, retries, workflow versioning | Backend, AI platform |
| Reliability patterns | Transactional outbox + saga + circuit breakers | Executor writes audit + emits events without dual-write bugs | Backend, SRE |
| Web framework | go-zero / Kratos | Only if a JD explicitly asks for a Go microservice framework | Backend (as required) |
| Streaming | Flink / PyFlink or Flink SQL | Windowed incident stats, alert-storm/CEP analytics on Kafka | Big data, real-time, AI Infra |
| Batch | PySpark + Parquet + MinIO | Archive events/eval results and compute reports | Big data, data platform |
| Hadoop (low priority) | Minimal HDFS + Hive + Spark | Only when a JD explicitly asks for Hadoop; heavy and dated | Big data (if required) |
| Kafka depth | Schema Registry (Protobuf/Avro) + Connect/Debezium | Data contracts, CDC/outbox sinks | Backend, data engineering |
| Kafka depth | Transactions/EOS with franz-go + multi-broker drill | Compare at-least-once+idempotency with EOS; rebalance/ISR/ACL | Backend, SRE |
| Analytics | ClickHouse | Event/eval analytics in Grafana | SRE, big data |
| Agent platform | OPA policy, Neo4j GraphRAG, Langfuse | Tool authorization as code, dependency-graph RCA, LLM observability | AI Infra, SRE |
| Demo UI | Streamlit incident/approval console | Small demo console; not a full frontend | Demo support |

Kafka is already a first-class part of the project (partitions, consumer groups,
manual offset commits, idempotency, windows, retries, DLQ, lag, replay). The T3
monitoring work adds broker/consumer-group runtime visibility; the deeper Kafka
options above remain unscheduled.

## Definition of done (core)

A real K8s fault produces an incident, the agent reaches Prometheus/K8s data via
MCP → gRPC tool service and returns a root cause with evidence/citations, the
executor enforces approval and writes an audit record, the 192-run evaluation is
reproducible, reliability tests pass, and the README explains the architecture,
results and limitations.
