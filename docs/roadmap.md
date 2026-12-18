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
      Diagnosis, guardrails; unit-tested with a fake LLM (live LLM pending).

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
- [ ] Live LLM verification with a real API model (needs `LLM_API_KEY`/`LLM_MODEL`).
- [x] Go gRPC tool service code: Prometheus query, K8s read-only
      describe/events/logs, capacity calculator, read-only allowlist, timeouts,
      rate limits and audit (implemented + unit-tested).
- [x] Python FastMCP server exposes `query_metrics`, `k8s_describe`,
      `k8s_logs`, `k8s_events` and `calculate_capacity` and calls the gRPC tool
      service (live-verified 2026-12-18; [docs/mcp-acceptance.md](mcp-acceptance.md)).
- [ ] Add the RAG search tool (Chroma) to the FastMCP server.
- [x] Agent guardrails: read-only tools only, tool allowlist, step budget,
      tool-result truncation, approval forcing, evidence-required schema
      (evaluation on/off arm still to be wired).
- [ ] RAG over real runbooks / incident notes / benchmark reports; citations
      required; RAG on/off comparison.
- [ ] Second scenario `capacity_plan`.
- [ ] Go executor: approval state machine, simulated execution, idempotent
      actions, Postgres audit (SQLite for unit tests).
- [ ] vLLM `/metrics` + TTFT degradation scenario.
- [ ] All 8 fault classes, 16 ground-truth scenarios.
- [ ] 192-run evaluation + RAGAS subset; reliability tests (kill consumer,
      duplicate delivery, replay); DLQ replay tool.
- [ ] Grafana 4 boards with real data (provisioned as code).
- [ ] README, architecture diagram, 90-second demo, per-role resume bullets,
      interview script.

## Tier 2 — extended additions (complete by 2026-12-27)

- [ ] Postgres 16 for executor audit/approval/action state (SQLite fallback for tests).
- [ ] Qdrant vector store, switchable with Chroma (`VECTOR_STORE`).
- [ ] RAGAS (faithfulness / context precision) on an evaluation subset, versioned.
- [ ] OpenTelemetry tracing across Go/Python; W3C traceparent through Kafka
      headers; Tempo/Jaeger + Grafana.
- [ ] Makefile one-command targets; GitHub Actions CI (Go/Python lint, test, build).
- [ ] k6 load test report: throughput, P95, lag, 0 lost events, duplicate action rate 0.
- [ ] Platform self-observability: lag/DLQ/error-rate alerts, runbooks.

## Tier 3 — prioritized additions (committed, 2026-12-28–29)

- [ ] Helm chart deploying the Go/Python services into kind; KEDA scales the
      aggregator from Kafka lag (ScaledObject) with a documented scale-up/down run.
- [ ] Kafka runtime monitoring: kafka-exporter / JMX exporter, broker and
      consumer-group metrics in Prometheus, Grafana panels, alert rules and runbook.

(gRPC tool service is built in the core tool layer above, not here.)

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
