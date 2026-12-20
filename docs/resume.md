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
- Delivered **Helm + KEDA**: Go/Python services deployed into kind (k8s
  v1.37.0); KEDA 2.21.2 ScaledObject scales the aggregator 0→3 on Kafka lag;
  live drill 0 → 3 replicas at t+11 s → back to 0 at t+39 s, with
  `ScaledTargetDeactivated` events verified ([tier3.md](tier3.md)). The
  upstream chart prints an "untested on v1.37" warning; the drill itself is
  verified on 1.37, other K8s versions are not tested.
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
  (Qdrant switchable) + ONNX all-MiniLM-L6-v2; current corpus **291 chunks /
  22 sources** (217 snapshot used for RAGAS/top-k/hybrid) over runbooks,
  benchmark reports and architecture; `search_runbook` returns `file#section`
  citations; 20 Chroma retrieval tests + 29 Qdrant tests.
- Built the **evaluation harness** for a 16-scenario × 3-round × 4-arm (RAG on/off
  × aggregation on/off) **192-task** live evaluation; 384 diagnoses, 2,379 LLM
  calls; kept faults live during diagnosis, replayed real raw events through the
  real aggregator on/off, and recorded cost/quality trade-offs
  ([eval-results.md](eval-results.md)).
- Result: **RAG-on 100% root-cause accuracy** vs 95.8%/97.9% RAG-off; citation
  100% vs 0%; evidence completeness 100% vs 75–81%; aggregation-on cut LLM
  calls **66%** (~2.95×) at equal or better accuracy; 4/4 negative samples
  behaved as required. Tool-set exact match is 81.2% RAG-on; the RAG-off 0% is
  mechanical (expected core set includes `search_runbook`), so tool-selection
  capability is better read from mean tool recall: **94.3% vs 51–55%**.
- Built a **real vLLM TTFT fault path**: vLLM 0.31 serving Qwen2.5-1.5B on a
  local GPU, observed TTFT/queue/KV metrics, alert + runbook; reproduced
  concurrency queueing (P95 2.42 s) and KV-cache pressure (KV 91–98%, P95 ~7 s)
  with unique long prompts ([vllm-ttft.md](vllm-ttft.md)).

### Reliability / data platform engineer

- Built a **real-Kafka reliability suite** (`scripts/reliability/`, 331/331
  assertions across 4 isolated scenarios — a checklist count, not a coverage
  or pass-rate metric):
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
  Chroma on the 214-chunk snapshot; live Qdrant 291 points with the same digest
  as live Chroma 291 chunks/22 sources) and real **RAGAS 0.4.4** subset n=24
  (faithfulness 0.8237 with n=21, context recall 0.8333; n=12 baseline recall 0.9167)
  plus top-k tuning ([ragas.md](ragas.md), [rag.md](rag.md)).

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

- 5 metric Grafana boards + a Tempo tracing board, 16 real scenarios, 192-task
  evaluation, KEDA 0→3→0, Kafka runtime alerts, TTFT, RAG citations,
  approval/audit and a tested 90-second demo ([demo.md](demo.md)).

### P0/P1 extension (2026-12-19–20, post-freeze)

**AIOps / SRE / platform**

- Closed the **real execution loop**: opt-in Kubernetes backend behind the
  approval state machine for `patch_resources` / `scale_deployment` /
  `rollback_deployment`; OPA Rego policy with allow/deny reasons; post-action
  verification; approval console + webhook notify; MTTR/rollback/verification
  metrics; least-privilege RBAC. Real LLM-emitted action on pending-cpu:
  CPU 100→2, verified Running in **521 ms**; 3 unsafe ops denied with no cluster
  change; scale and rollback verified; 109 executor tests. See
  [remediation.md](remediation.md).
- Added **SLO/error budget + logs + paging**: 6 SLOs, 66 recording + 12 burn
  rules, 39-panel `edap-slo` board (78/78 queries with data), Loki/Promtail log
  shipping, and live paging of SLO/Platform/Kafka alerts while preserving the
  *Fault→gateway chain. See [slo.md](slo.md), [logs.md](logs.md).
- Built **cloud-ready AWS package** (Terraform VPC/EKS/MSK/RDS/ElastiCache/ECR/
  IAM/Secrets; ArgoCD app-of-apps + overlays; prod PDB/NetworkPolicy/
  ExternalSecret; GHCR release with SBOM/scan/sign) — **static-validated only**
  (terraform validate, helm/kubeconform/kustomize/actionlint; ESO/KEDA/KPS charts
  rendered with our values; multi-platform lock; executor-real prod RBAC/policy/
  token wiring), no cloud applied and no ArgoCD sync. See [cloud.md](cloud.md).

**LLM / Agent application**

- Added **structured remediation output** (`operation`/`namespace`/`deployment`/
  `params`, prompt `2026-12-19.2`) so the agent's proposals can be executed by
  the opt-in real backend after human approval; guardrails still force approval.
- Built **incident memory + feedback** (case store, similar-case retrieval,
  executor-outcome feedback) and a **multi-alert correlator**. Full live storm:
  **6 alerts → 3 correlated incidents** (storm A 3→1, −66.7%), precision/recall
  1.0, correlated agent root cause correct with `rollback_deployment`. Small
  memory A/B (n=4): both arms 4/4 root cause, **no accuracy/latency lift** —
  reported honestly. See [memory.md](memory.md), [correlation.md](correlation.md).
- Productionized RAG: 291-chunk live Chroma/Qdrant index (217 measured snapshot) with stale detection and
  rollback, hybrid BM25+dense (ties dense; dense default), 12 ONNX threads +
  query cache (embedding 478→18 ms; search cold 21 ms / warm 1.8 ms), citation
  validator + evidence gate + retrieval trace, real RAGAS n=24 (faithfulness
  0.8237 n=21, recall 0.8333; OOM citation gaps explained). See
  [rag.md](rag.md), [ragas.md](ragas.md).
- Built a **security/robustness red-team suite**: prompt injection (alert
  annotations, pod logs/labels, poisoned memory, exfiltration requests),
  unauthorized actions, LLM 429/timeout/invalid-key, MCP/tool outage, executor
  bearer auth — **38/38 cases**, 3 documented gaps. See [security.md](security.md).
- **Prompt-change smoke (`2026-12-19.2`)**: 16 real fault scenarios × 1 round ×
  RAG-on/agg-on live → **16/16 correct** (100% root cause, evidence and citation;
  tool-exact 75%, mean recall 92.7%; 106 LLM calls; 0 errors); 4/16 emitted
  structured remediation actions. This closes the "E2 was prompt 19.1" gap
  without changing E2; see [eval-results-p2.md](eval-results-p2.md).

**Backend / platform**

- Real K8s executor backend + OPA policy + UI/notify + verification metrics;
  109 executor tests + 7 policy tests; `go vet/test/build` green; Helm RBAC
  verified with `auth can-i` (patch deployments in `faults` only).
- Correlator as a real Kafka consumer/producer; case memory JSONL + feedback API;
  `schemas/incident.json` extended for the optional `correlation` object.

### MCP hardening (P1-G, complete 2026-12-20)

See [mcp-hardening.md](mcp-hardening.md): bearer auth (`MCP_AUTH_TOKEN`;
unauthenticated shared `:18065` → 401, 16/16 raw checks), agent client bearer
header + per-call traceparent interceptor, **20 runbook resources + 2 prompts**
(official `mcp` 1.30.0 and langchain-mcp-adapters tested), traceparent through
MCP→gRPC (15-span MCP trace; full `/diagnose` 61 spans), 68 new tests (204
passed/45 skipped). Residual: no OAuth 2.1/per-user identity/token rotation/TLS,
no per-tool policy, Go tool-service not instrumented; shared `:18065` is
auth-on, token in gitignored `.env`.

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
8. **What would you do next?** P0/P1 follow-up now adds real K8s remediation,
   memory/correlation, RAG productionization, SLO/Loki/paging, security
   evaluation and a static cloud package; next would be the narrated demo
   recording, MCP auth/OAuth hardening, in-cluster real executor + GitOps/
   ArgoCD sync on a real cloud, and multi-broker HA/tenant isolation.
9. **What are the limitations?** Single-node lab, RF=1, simulated execution,
   no API auth, deterministic rubric, retained gaps in
   [tier3.md](tier3.md) / [eval-results.md](eval-results.md).

## 口径与边界（面试前必读）

- **192 vs 384**：192 是任务数（16 场景 × 3 轮 × 4 臂）。聚合关闭的两臂中，每个任务要对 3 条 incident（真实告警 + 2 条重复通知）各诊断一次；聚合开启的两臂只诊断合并后的 1 条。因此 384 = 2 臂 × 48 任务 × 3 + 2 臂 × 48 任务 × 1。192 是评测规模，384 是实际执行诊断数。
- **3 轮不是 3 次独立故障**：temperature=0，同一场景 3 轮复用同一批 3 条 incident；它验证的是稳定性/可复现性，不是跨故障泛化。每个场景只有 1 次真实告警采集。
- **唯一的合成环节**：每个场景另外 2 条重复通知是通过真实网关、同一 fingerprint 注入的（Alertmanager 的 `repeat_interval` 为 1h，等不到自然重发）；走的是真实 gateway → Kafka → aggregator → Redis 链路。其他输入、指标和 runbook 都是真实的。
- **E1 → E2 的定向重跑**：`crashloop-02`、`ttft-02`、`http5xx-02` 在 harness 修复后只重跑这三个场景；E1 基线用最终 rubric 重新打分。两件事都写在 [eval-results.md](eval-results.md)，不要隐藏。
- **工具指标**：`tool_exact` 是“期望核心工具集合完全一致”，且核心集合包含 `search_runbook`，所以 RAG-off 的 0% 是评分规则使然，不能当模型能力证据；能力看 `mean_tool_recall`（RAG-on 94.3% vs RAG-off 51–55%）。RAG-on 的 `tool_exact` 81.2% 表示仍有约 19% 任务没有恰好选全所有预期工具。
- **RAGAS 不是正确率**：只跑了 24/96 个 RAG-on 答案（n=12 基线 + n=12 扩展；faithfulness 实际 n=21/23，3 个 `IncompleteOutputException`），DeepSeek 判官、无人工校准，且上下文是从引用重建的（E2 未持久化原始 top-k 检索结果）。n=24 结果：faithfulness 0.8237、answer relevancy 0.6774、context precision 0.7247、context recall 0.8333；n=12 基线 recall 0.9167。`answer_relevancy`/`context_precision` 是最弱两项：前者会惩罚长结构化诊断，后者受宽上下文影响，均不宜当正确率；`faithfulness`/`context_recall` 是更有意义的信号。recall 下降来自 3 个 OOM 漏引（`oom-02` 未引 Variant B；`oom-01/r3` 参考句与证据措辞冲突）与 `imagepull-01` 判官翻转。正确率口径仍以确定性 rubric 的根因准确率为主。
- **331/331 是断言数**：4 个隔离场景（kill/restart、重复投递、已提交位点重放、毒消息→DLQ→replay）的 checklist 断言，不是覆盖率/通过率；Go 侧另有 18 个测试。k6 是一次 300 事件/30 s 有界压测；平台自监控 6 条告警中 2 条真实触发、4 条 loaded-only。
- **KEDA**：在 kind k8s v1.37.0 上真实完成 0→3→0 并出现 `ScaledTargetDeactivated`；KEDA 2.21.2 上游仅提示“未在 1.37 测试”，不是未验证项；其他 K8s 版本未验证。
- **执行器**：默认仍是模拟执行；P0-A 增加了 opt-in 真实 K8s 后端（`EXECUTOR_BACKEND=kubernetes`），真实 LLM 动作已批准→patch→校验 Running，OPA 拒绝 3 个危险动作，scale/rollback 已真验。边界：真实后端以 host 二进制 + admin kubeconfig 运行（未在 kind 内做 helm 升级/生产 RBAC 实测）；verification-failure 与 `to_revision` 仅单测；17-span 主 trace 的 executor 跳来自临时容器；`:18071` 运行的二进制缺 UI 卡片修复（源码/`:18072` 已修）。
- **双 aggregator**：本机验证时 host Compose 与 kind release 并存；k6 时为避免同一条事件被两个 consumer group 各生成一次 incident，临时 paused kind 的 ScaledObject。这是本地验证编排，不是生产拓扑；生产应为单一逻辑 consumer（或明确的分区/租户隔离）。同理，单机单 broker RF=1 不代表高可用。
- **P0/P1 的适用边界**：192 任务 E2 评测**没有**在 prompt `2026-12-19.2` 上重跑；改用一个 **16 场景 × 1 轮 × RAG-on/agg-on 的真实 live smoke**（16/16 根因正确，证据/引用 100%，tool-exact 75%，mean recall 92.7%，0 错误），它不替代 192 任务、也不重估 RAG-off/聚合-off 消融。memory A/B 仅 n=4（两边 4/4，未显示提升）；storm 是“1 个真实 crashloop 故障 + 5 条合成告警”的一次运行（真实网关/aggregator/agent），不是多次独立故障；RAGAS n=24 中 faithfulness 仅 n=21/23、OOM 漏引与判官翻转已解释；SLO 只有 2/12 告警被实弹触发，10 条 loaded-only；安全 PI-2 的 live action 行仍显示 prompt 19.1（API 运行为 19.2）；云包仅静态验证（无 terraform plan/apply、无 ArgoCD sync）；MCP 加固已完成 bearer/resources/tracing，OAuth/TLS/按工具策略仍是后续。服务状态：共享 API/host consumer 为 19.2，kind agent-consumer 临时缩到 0；`faults` 已清空，演示脚本会重建 pending 故障。
- **面试时主动说边界**：单机 lab、RF=1、确定性 rubric、无人工 RAGAS 校准、上下文重建、单次采集、执行模拟、无鉴权/多租户。主动说比被问出来强。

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
| Real K8s closed loop | LLM action `72da934c…` approved → patch pending-cpu CPU 100→2 → verified Running 521 ms; 3 OPA denies; 109 executor + 7 policy tests |
| Memory + correlation | A/B n=4: both 4/4 root cause, no lift; storm 6 alerts→3 correlated, storm A 3→1 (−66.7%), P/R 1.0, agent root cause correct + rollback |
| RAG productionization | 291 live / 217 measured; embedding 478→18 ms; search 506→21 ms cold / 1.8 ms warm; citation gate + trace |
| RAGAS n=24 | faithfulness 0.8237 (n=21), answer relevancy 0.6774, context precision 0.7247, context recall 0.8333 (n=12 baseline 0.9167) |
| Prompt `.2` smoke | 16/16 root cause, evidence/citation 100%, tool-exact 75%, mean recall 92.7%, 106 LLM calls, 0 errors (1 round, RAG-on/agg-on; E2 stays official) |
| SLO / logs / paging | 66 recording + 12 burn rules, 6 SLOs, board 39 panels / 78 queries; Loki logs; 3 live pages (SLO/Platform/Kafka) |
| Security / robustness | 38/38 cases (injection 3/3, unauthorized 5/5, memory 2/2, robustness 14/14, auth 9/9+5/5); 3 gaps |
| Cloud package | Terraform fmt/validate, helm/kubeconform/kustomize/actionlint green — static only; no plan/apply/Argo sync |
| MCP hardening | 401 without token on :18065; 20 resources + 2 prompts; 15-span MCP trace / 61-span diagnosis; 68 new tests; OAuth/TLS/per-tool policy remain future |
| Qdrant / top-k | 33/33 top-5 parity; keep top-k 5 (citation hit 93.8% @3 → 100% @5/8) |
| Platform alerts | 6 rules + 6 runbooks; 2 fired/resolved live |
| Tracing | 17 spans / 4 services / 3 Kafka hops; traceparent in real headers; Tempo+Grafana |

> 读表提示：`tool-exact` 是期望工具集合完全一致（核心集合含 `search_runbook`；RAG-off 的 0% 是规则使然，能力看 mean tool recall 94.3% vs 51–55%）；RAGAS 是 24 样本、无人工校准的质量参考（faithfulness 有 3 个缺失值），`answer_relevancy`/`context_precision` 不宜当正确率；331/331 是 4 个场景的断言数，不是覆盖率；KEDA 已在 kind k8s 1.37.0 实测，其他版本未测；执行器默认模拟，真实后端为 opt-in；P0/P1 的 memory/storm/security 是聚焦评测，未重跑 192 任务。
