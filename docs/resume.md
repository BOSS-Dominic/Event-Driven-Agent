# Resume bullets and interview script

Use these as a menu: pick the bullets that match the role and keep the numbers
you can explain. Every number below is backed by a file in this repository
(links inline); none is extrapolated.

## Project one-liner

**Event-Driven AIOps Agent Platform (EDAP)** — an event-driven incident-triage
platform: real Kubernetes/vLLM faults → Prometheus/Alertmanager → Kafka → Go
ingestion/aggregation → LangGraph agent with RAG + MCP/gRPC read-only tools →
human-approved Go executor with Postgres audit; evaluated with 192 live tasks.

Tech: Go 1.27, Kafka (KRaft), Redis, Postgres 16, Python 3.10, LangGraph,
FastMCP/MCP, gRPC/Protobuf, Chroma + ONNX embeddings, vLLM 0.31, Prometheus,
Alertmanager, Grafana, Helm, KEDA, kind, Docker Compose.

## Resume bullets by role

### AIOps / SRE / 可观测性平台

- Built an end-to-end **event-driven incident pipeline** on kind + Kafka:
  Alertmanager webhook → Go gateway (deterministic `event_id`) → Go aggregator
  (manual offset commits, Redis idempotency, 5-minute fingerprint window,
  bounded retry, DLQ) → `incidents`; verified **8 fault classes / 16 scenarios**
  with real Kubernetes faults, vLLM load and HTTP fault injection
  ([fault-matrix.md](fault-matrix.md)).
- Designed and fired **real Prometheus alert rules** for pod pending/crashloop/
  OOM/image-pull/PVC, consumer lag (slow consumer + consumer down), HTTP 5xx
  (504 timeout + 500 retry storm) and vLLM TTFT; fixed alert-rule defects found
  only under real faults (fast-crash restart detection, PVC-blocked pods,
  KSM labels, lag grouping).
- Implemented **Kafka runtime observability**: kafka-exporter → Prometheus →
  5 alert rules + 23-panel Grafana board; `KafkaExporterDown` and
  `KafkaConsumerGroupLagHigh` were fired live (the lag alert with a 20,000-event
  burst) ([tier3.md](tier3.md)).
- Delivered **Helm + KEDA**: Go/Python services deployed into kind; KEDA
  ScaledObject scales the aggregator 0→3 on Kafka lag; live drill 0 → 3 replicas
  at t+11 s → back to 0 at t+39 s ([tier3.md](tier3.md)).
- Built **five Grafana metric dashboards + a Tempo tracing board as code**
  (Event Pipeline, Kafka & Consumer Lag, HTTP 5xx & API Health, vLLM Serving,
  Kafka Runtime, Tracing), provisioned via ConfigMaps and verified with real
  data ([grafana.md](grafana.md)).
- Instrumented the Go and Python halves with **OpenTelemetry**: W3C `traceparent`
  in real Kafka record headers across gateway → aggregator → agent consumer →
  tools → actions → executor; **one 17-span trace across 4 services** in Tempo
  2.7.2, known traceparent honored, Grafana Tempo datasource + board; opt-in
  no-op when the OTLP endpoint is unset ([otel.md](otel.md)).

### LLM / Agent application engineer

- Built a **LangGraph incident-triage agent** (`agent → tools → finalize`) with
  structured Pydantic `Diagnosis`, mandatory evidence, severity/suggestion,
  read-only tool allowlist, step budget, tool-result truncation and
  approval-forcing guardrails; FastAPI `/healthz` + `/diagnose` and a manual-commit
  Kafka consumer producing deterministic `actions` ([agent-progress.md](agent-progress.md)).
- Added **runbook RAG**: heading-aware Markdown chunking (800/120), local Chroma
  + ONNX all-MiniLM-L6-v2, 121 chunks over 10 runbooks + benchmark + architecture;
  `search_runbook` returns `file#section` citations; 20 RAG tests.
- Built the **evaluation harness** for a 16-scenario × 3-round × 4-arm (RAG on/off
  × aggregation on/off) **192-task** live evaluation; 384 diagnoses, 2,379 LLM
  calls; kept faults live during diagnosis, replayed real raw events through the
  real aggregator on/off, and recorded cost/quality trade-offs
  ([eval-results.md](eval-results.md)).
- Result: **RAG-on 100% root-cause accuracy** vs 95.8%/97.9% RAG-off; citation
  100% vs 0%; tool-set exact 81.2% vs 0%; evidence completeness 100% vs 75–81%;
  aggregation-on cut LLM calls **66%** (~2.95×) at equal or better accuracy;
  4/4 negative samples behaved as required.
- Built a **real vLLM TTFT fault path**: vLLM 0.31 serving Qwen2.5-1.5B on a
  local GPU, observed TTFT/queue/KV metrics, alert + runbook; reproduced
  concurrency queueing (P95 2.42 s) and KV-cache pressure (KV 91–98%, P95 ~7 s)
  with unique long prompts ([vllm-ttft.md](vllm-ttft.md)).

### Reliability / data platform engineer

- Built a **real-Kafka reliability suite** (`scripts/reliability/`, 331/331 checks):
  120-event mid-stream hard kill/restart with **0 lost events, 0 duplicate
  incidents, 120/120 incidents** (~22 s recovery from the 30 s session timeout);
  duplicate `event_id`/fingerprint semantics (processed 2 / duplicate 2 /
  suppressed 2); committed-offset replay (0 extra incidents); poison→DLQ→replay.
- Built **`cmd/dlq-replay`**: dry-run, `--limit`, repair/normalise malformed
  payloads, requeue with a new event_id and provenance (`_replay`), verified
  across 3 fingerprints × 3 windows; 18 Go tests.
- Ran a **k6 v1.8.3** load test: 300 events/30 s at 10 req/s → 300/300 HTTP 202,
  p95 18.9 ms, **0 lost events**, 6 incidents → 6 actions, **duplicate action
  rate 0**, lag 0 at peak ([loadtest.md](loadtest.md)).
- Added **platform self-observability**: 6 PrometheusRule alerts + 6 runbooks;
  `PlatformAggregatorDLQGrowth` and `PlatformLagExporterDown` fired/resolved
  live; non-overlapping with fault/Tier 3 rules ([platform-observability.md](platform-observability.md)).
- Added **Qdrant** as a switchable RAG backend (33/33 top-5 citation parity with
  Chroma, 214 points) and real **RAGAS 0.4.4** subset (faithfulness 0.8337,
  context recall 0.9167) plus top-k tuning ([ragas.md](ragas.md), [rag.md](rag.md)).

### Backend / platform engineer

- Implemented a **Go action executor** with an approval state machine
  (`proposed → pending_approval → approved → executed`, plus rejected/failed),
  idempotent `action_id`, simulated execution only, HTTP approval/audit API and
  **Postgres 16** persistence; real action approved/executed and duplicate
  redelivery ignored; 80 executor tests including 11 real-Postgres tests
  ([executor.md](executor.md)).
- Built a **gRPC tool service** (Protobuf) with auth, namespace allowlist, rate
  limiting, timeouts and audit logging; exposed read-only Prometheus/Kubernetes/
  capacity tools through a FastMCP server (6 tools) and a typed Python client.
- Added **Makefile + GitHub Actions CI** (Go vet/test/build, Python ruff + unit
  tests, YAML/harness syntax) and **capacity planning** with a deterministic
  calculator (KV-bound 3 replicas vs throughput-only 1; all 6 checks pass)
  ([capacity-plan.md](capacity-plan.md)).
- Ran real fault-injection tests and fixed defects surfaced only end-to-end:
  Kafka producer/offset semantics, DLQ commit ordering, replica metadata,
  KEDA listener addressing, and delayed-Alertmanager-notification handling in
  the evaluation harness.

### Full-stack / platform demo

- 5 Grafana boards, 16 real scenarios, 192-task evaluation, KEDA 0→3→0, Kafka
  runtime alerts, TTFT, RAG citations, approval/audit and a 90-second demo
  ([demo.md](demo.md)).

## Interview script (5–8 minutes)

1. **What did you build?** One paragraph: real faults → alert chain → Kafka →
   Go aggregation → LLM agent with RAG and read-only tools → human-approved
   executor → audit; plus evaluation and operations.
2. **Why Kafka?** Decouples alert ingestion from diagnosis; raw events replayable;
   consumer groups let host/kind consumers coexist; partitions by fingerprint
   preserve ordering; manual commits give at-least-once with idempotent handling.
3. **Walk me through idempotency.** Gateway `event_id = UUIDv5(fingerprint,
   startsAt, status)`; aggregator checks Redis `processed:<event_id>` and
   `window:<fingerprint>:<window_start>`; manual commit only after markers and
   produce; duplicate alerts → `duplicate`; same fingerprint inside 5 min →
   `suppressed`; `AGGREGATION_WINDOW=0` disables windowing for the eval arm.
4. **Why is the evaluation design trustworthy?** Real faults stay active while
   the 12 tasks for a scenario run, so live K8s/Prometheus evidence exists;
   raw events (real alert + 2 gateway repeats) are replayed through the real
   aggregator; RAG/aggregation arms differ only in the intended switches;
   3 rounds/stability; deterministic rubric and artifacts saved. Caveats:
   keyword rubric (not human judge), one acquisition/scenario, synthetic repeats,
   targeted reruns after harness fixes—all documented.
5. **What did RAG actually buy?** Citation 100% vs 0%; tool-set exact 81.2% vs
   0%; hard variant discrimination (slow consumer vs down; retry storm vs
   timeout; KV-cache vs queueing). RAG also added ~5% LLM calls. The hard
   failures left in E2 are RAG-off only.
6. **Why did you build the executor and why simulate?** The agent must not have
   write tools; proposals require human approval; the executor proves the
   state/audit/idempotency path without risking real clusters; real K8s execution
   is a deliberate next step.
7. **What broke under real testing?** Fast crashloops never exposed
   `CrashLoopBackOff` at scrape time → added restart-rate branch; PVC-blocked
   pods fired Pending → exclusion; lag alert needed a sustained 20k burst; TTFT
   metrics disappeared with `--disable-log-stats`; KEDA needed a KIND listener
   and `crane` mirror; delayed Alertmanager notifications contaminated captures
   → label filters + sustained-clear wait.
8. **What would you do next?** Tier 2 is complete (Qdrant, RAGAS/top-k,
   reliability/DLQ replay, k6, platform alerts, OpenTelemetry+Tempo); next would
   be the narrated demo recording, real executor backends, auth/multi-tenancy,
   and multi-broker HA testing.
9. **What are the limitations?** Single-node lab, RF=1, simulated execution,
   no API auth, deterministic rubric, retained gaps in
   [tier3.md](tier3.md) / [eval-results.md](eval-results.md).

## Numbers to remember

| Item | Value |
|---|---|
| Fault classes / scenarios | 8 / 16 (+ 4 negatives) |
| Evaluation | 192 tasks, 384 diagnoses, 2,379 LLM calls |
| RAG root-cause accuracy | 100% vs 95.8%/97.9% (RAG-off) |
| Citation / tool-exact / evidence | 100% / 81.2% / 100% (RAG-on) vs 0% / 0% / 75–81% (RAG-off) |
| Aggregation saving | 1,776 → 603 LLM calls (−66%, ~2.95×) |
| KEDA drill | 0→3 at t+11 s, back to 0 at t+39 s |
| Kafka alerts fired | `KafkaExporterDown`, `KafkaConsumerGroupLagHigh` |
| TTFT probes | P95 2.42 s (queueing), P95 ~7 s / KV 91–98% (cache pressure) |
| Grafana | 5 metric boards + tracing board, real data, screenshots under `docs/images/` |
| Executor | 80 tests incl. 11 Postgres; real action approved+executed, duplicate ignored |
| Reliability | 331/331 checks; 120-event kill/restart: 0 lost, 0 dup, 120 incidents; 18 Go tests |
| k6 | 300 events/30 s, 300×202, p95 18.9 ms, 0 lost, duplicate action rate 0 |
| RAGAS (12 samples) | faithfulness 0.8337, answer relevancy 0.6724, context precision 0.7274, context recall 0.9167 |
| Qdrant / top-k | 33/33 top-5 parity; keep top-k 5 (citation hit 93.8% @3 → 100% @5/8) |
| Platform alerts | 6 rules + 6 runbooks; 2 fired/resolved live |
| Tracing | 17 spans / 4 services / 3 Kafka hops; traceparent in real headers; Tempo+Grafana |
