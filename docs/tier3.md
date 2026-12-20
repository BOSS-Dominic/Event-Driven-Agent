# Tier 3 — Helm + KEDA lag scaling and Kafka runtime monitoring

_Status (2026-12-19 ~11:25 UTC): **live rollout complete and verified** — KEDA
scales the kind aggregator from real Kafka consumer lag (0→3→0), the kind
pipeline runs end-to-end (gateway/MCP/tool-service/agent/executor/Postgres), and
Kafka runtime metrics + alerts + a Grafana board are live in the existing
Prometheus/Alertmanager/Grafana. Remaining gaps are listed honestly in
[Gaps and limitations](#gaps-and-limitations); none blocks the two Tier 3
roadmap bullets. Read [Current status](#current-status-2026-12-19) first, then
[Verified runbook](#verified-runbook-reference)._

Tier 3 has two deliverables (see `docs/roadmap.md`):

1. **Helm chart + KEDA**: deploy the Go services and the Python MCP server /
   agent into kind; KEDA scales the aggregator from Kafka consumer lag, with a
   documented scale-up/scale-down run.
2. **Kafka runtime monitoring**: kafka-exporter against the Compose broker,
   broker/consumer-group metrics in the existing kind Prometheus, alert rules,
   a Grafana board and a runbook.

---

## Current status (updated 2026-12-19)

### Live evidence (2026-12-19)

- **Kafka `KIND` listener + kafka-exporter (applied 11:05 UTC).**
  `docker compose -f deploy/compose.yml up -d kafka` recreated only `edap-kafka`
  (healthy in 6s; `kafka-data` volume preserved). Config now has
  `KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:29092,KIND://:29093`
  and `ADVERTISED ... KIND://host.docker.internal:29093`; both 29092 and 29093 are
  published. Data preserved: **162 topics before and after**, including
  `raw_events` (3 partitions, RF 1), `incidents`, `actions`, `dead_letter`,
  `__consumer_offsets`; the host `aggregator` group's committed offsets were
  identical before/after (`raw_events` p0=970, p1=2338, p2=1087) and the host
  aggregator reconnected with lag 0. `kafka-init` re-ran idempotently (exit 0).
  `edap-kafka-exporter` started (separate container; does not restart Kafka);
  `http://127.0.0.1:9308/metrics` returns ~184 KB and all expected series
  (`kafka_brokers 1`, `kafka_topic_partitions`, `kafka_topic_partition_{current_offset,oldest_offset,in_sync_replica,leader,replicas,under_replicated_partition}`,
  `kafka_consumergroup_{lag,current_offset,current_offset_sum,lag_sum,members}`).
  Evidence: `logs/tier3/pre-kafka-recreate.txt`, `kafka-recreate.txt`.
- **Prometheus upgrade + alerts + board (applied 11:06 UTC).**
  `helm upgrade monitoring` moved the release from revision 5 to **6** (chart
  96.8.1 unchanged). Prometheus and Alertmanager pods were **not restarted**
  (operator/sidecar reloaded config; pods still 22h old). Targets after upgrade:
  `edap-go-services` **9101, 9102, 9103, 9104, 9105, 18080 all `up`** (vLLM on
  18080 untouched); new `kafka-exporter` target `host.docker.internal:9308` `up`;
  4 ServiceMonitor targets `edap-gateway`, `edap-lag-exporter`,
  `edap-tool-service`, `edap-fault-http` `up` (the aggregator has 0 replicas
  when idle, so no target — no TargetDown). Alertmanager route/config unchanged:
  default `null`, `webhook` route matcher is still exactly
  `alertname=~"KubePodPendingFault|KubePodCrashLoopFault|KubePodImagePullFault|KubePodOOMKilledFault|KubePVCPendingFault|KubeKafkaConsumerLagFault|KubeHTTP5xxFault|VLLMTTFTDegradation"`.
  PrometheusRule `tier3-kafka-runtime`: 5 rules loaded, `health=ok`, `state=inactive`.
  Evidence: `logs/tier3/monitoring-pre-upgrade.txt`, `monitoring-post-upgrade.txt`.
- **`edap` Helm release (11:06 UTC).** `helm list -A`: `edap` in namespace `edap`,
  chart `edap-0.1.0`, revision 1, `deployed`. 8 pods Running
  (gateway, lag-exporter, tool-service, executor, fault-http, mcp, agent-api,
  agent-consumer; the aggregator is at 0 replicas until KEDA activates it).
  `ScaledObject edap-aggregator`: MIN 0 / MAX 3, READY True, ACTIVE False;
  HPA `keda-hpa-edap-aggregator` uses external metric `s0-kafka-raw_events`
  with target averageValue 100. KEDA events: `ScaledObjectReady` and
  `KEDAScaleTargetDeactivated ... from 1 to 0` — KEDA read real lag 0 from Kafka
  through `host.docker.internal:29093` and scaled to zero.
  `edap-secrets` was created from the local `.env` (never printed/committed).
- **Kind components verified end-to-end.**
  - **MCP server**: `initialize` + `tools/list` → 6 tools (`query_metrics`,
    `k8s_describe`, `k8s_logs`, `k8s_events`, `search_runbook`,
    `calculate_capacity`). `tools/call query_metrics` for `up{job="kafka-exporter"}`
    returned `1.0` and `sum(kafka_brokers)` returned `1.0` — MCP → gRPC
    tool-service → in-cluster Prometheus works.
  - **tool-service → Kubernetes**: `k8s_events` in `faults` returned real recent
    events; `k8s_describe` node `aiops-worker` returned Ready/capacity; a
    non-existent pod returned `NOT_FOUND` (RBAC read path works).
  - **executor → Postgres/migrations**: `/healthz` →
    `{"auto_approve":false,"database":"ok","status":"ok"}`; migrations mounted
    from the chart ConfigMap (`/migrations`); `/audit` returns rows; it consumed
    `actions` from Kafka via `host.docker.internal:29093` as group `executor`.
  - **agent API**: `/healthz` → `{"status":"ok","agent_ready":true,"model":"deepseek-chat"}`;
    `POST /diagnose` returned HTTP 200 with a structured Diagnosis (7 evidence
    items; status `insufficient_evidence` because the `faults` namespace is empty
    after the eval cleanup — expected for a smoke incident). Evidence:
    `logs/tier3/agent-diagnose.json`.
  - **agent consumer → MCP → LLM → actions → executor**: the consumer connected
    to `http://edap-mcp:18065/mcp`, called `https://api.deepseek.com/v1/chat/completions`
    (HTTP 200) and produced actions; the kind executor recorded them in Postgres
    (`proposed` → `pending_approval`, then a second delivery with the same
    deterministic `action_id` was logged as `duplicate action delivery ignored`).
    Example from the 20,000-event drill: action `69d6e4c2-3ef9-5dbb-9722-334c82851102`
    for incident `0eb46a04-1ef2-5fd1-a0f1-161eff2c225b`; audit rows `proposed`,
    `pending_approval`, `duplicate_delivery` at 11:21:42/11:21:51.
    (The consumer restarted twice at startup before the MCP pod was ready —
    it connects to MCP during startup and does not retry; once MCP was up it
    stayed Running/serving. See Gaps.)
  - **gateway**: `/healthz` → `ok` (parallel deployment; Alertmanager still posts
    to the host Compose gateway at `host.docker.internal:18000`).
- **KEDA scale run 0→3→0 (real lag).** `scripts/tier3-lag-drill.ps1 -Count 600`
  (11:09:29–11:10:18): baseline replicas 0, lag 0; 600 single-fingerprint events
  produced in 1.5s → lag 600; t+11s replicas **3** (HPA 1/3, lag 252); t+15s
  lag 0; t+25s replicas 1; t+39s replicas **0**. Peak 3, time to peak 11s, time
  back to 0 39s. HPA events: `Scaled up replica set ... 0 to 1`, `New size: 3;
  reason: external metric s0-kafka-raw_events ... above target`, `New size: 1;
  reason: All metrics below target`, `Scaled down ... 1 to 0`. The `aggregator-k8s`
  offsets advanced from 970/2338/1087 to 1170/2538/1287 (+200 per partition,
  exactly 600). The 600 events produced at most one incident per aggregator
  (window suppression), so the drill is LLM-cost-light. Evidence:
  `logs/tier3/keda-drill-20261219-110929.log`, `keda-drill-evidence.txt`.
- **Alert drill 1 — `KafkaExporterDown` (11:10:45–11:12:39).** Stopped **only**
  `edap-kafka-exporter` (Kafka/consumers stayed up); `up{job="kafka-exporter"}`
  went 1→0; alert `pending` from 11:11:08, **`firing` at 11:12:08** with
  Alertmanager `active=1`; started the exporter again; **resolved at 11:12:39**
  (Prometheus state `none`, Alertmanager active 0, `up=1`). Evidence:
  `logs/tier3/alert-drill-exporter-down-20261219-111045.log`.
- **Alert drill 2 — `KafkaConsumerGroupLagHigh` (11:13:09–11:23:05).** With the
  aggregator capped at 1 replica (`ScaledObject min/max=1`), a 20,000-event
  single-fingerprint burst took lag to **19,718** (11:21:35). Alert went
  `pending` at 11:21:53 and **`firing` at 11:22:23** (Prometheus value 6,748,
  `activeAt=11:21:51.978Z`, `consumergroup=aggregator-k8s`; Alertmanager
  `state=active`, `startsAt=11:22:21.978Z`, summary "Kafka consumer group
  aggregator-k8s lag is high"). Restoring min 0 / max 3 scaled 1→**3** at
  11:22:24, lag hit 0 at 11:22:36, alert resolved at 11:22:54, replicas 1 at
  11:22:48 and **0 at 11:23:05**. (A first 4,000-event attempt drained in ~17s,
  so the alert only reached `pending` and cleared — too fast for the 30s `for`
  given the 15s scrape/eval cadence; the 20,000-event burst fixed that. The lag
  value is `sum(kafka_consumergroup_lag{consumergroup="aggregator-k8s"})`.)
  Evidence: `logs/tier3/alert-drill-lag-20261219-111307.log`,
  `alert-drill-lag-console.log`, `final-evidence-20261219.txt`.
- **Grafana board + screenshot.** ConfigMap applied, sidecar loaded the board:
  `GET /api/dashboards/uid/edap-kafka-runtime` → title "EDAP - Kafka Runtime
  (Tier 3)", 23 panels, version 1. Real screenshot captured at 11:22:59 during
  the 20,000-event drill with **non-zero live data**: brokers 1, topics 162,
  consumer groups 76, exporter target 1, under-replicated 0, offline 0,
  aggregator-k8s lag spike (~20K → 6K) across partitions, members 0→1→3,
  produce rate ~600 msg/s, ISR=replicas=1, leader 1, latest/committed offsets
  rising; no panel errors, no `/api/ds/query` HTTP errors. Screenshot:
  [`docs/images/grafana-edap-kafka-runtime.png`](images/grafana-edap-kafka-runtime.png)
  (captured with `scripts/tier3-screenshot.py --strict`).
- **Final resting state:** `edap` release deployed; aggregator at 0 replicas
  (KEDA idle, `SCALEDOBJECT READY=True ACTIVE=False`, min 0 max 3); no Kafka or
  Kube*Fault alerts firing; `aggregator-k8s`/`agent-k8s`/`executor`/`aggregator`
  lag 0; topics 162, consumer groups 76 (74 existing + `aggregator-k8s` +
  `agent-k8s`); monitoring release rev 6; KEDA release rev 1. Evidence:
  `logs/tier3/final-evidence-20261219.txt`.

### What was in the working tree at handoff (committed by root as `06e85ba`)

| Path | What it is | Status |
|---|---|---|
| `deploy/helm/edap/` | Helm chart: gateway, aggregator (KEDA target), lag-exporter, tool-service, executor, fault-http, MCP server, agent consumer, agent API; RBAC; migrations ConfigMap; ServiceMonitors; ScaledObject; NOTES | **Installed live** (`edap-0.1.0`, rev 1, deployed); validated by `helm lint`, `helm template`, client dry-run, KEDA server dry-run |
| `deploy/helm/keda/values.yaml` | KEDA chart values (chart 2.21.2; `watchNamespace: ""` cluster-wide, `pullPolicy: IfNotPresent`, image refs) | **Installed & verified live** (pods, CRDs, APIService, webhook, cert-rotation) |
| `deploy/python.Dockerfile` | Python image (FastMCP server, agent consumer, FastAPI) from `python/` context | **Built** (`edap-python:tier3`, 1.02 GB) and imported into both nodes; all three entrypoints exercised live |
| `deploy/compose.yml` | Kafka `KIND` listener (`29093`, advertised `host.docker.internal:29093`) + `kafka-exporter` service (`:9308`); existing services/volumes untouched | **Applied live 2026-12-19**; topics/offsets preserved; 29092+29093 published |
| `deploy/helm/kube-prometheus-stack-values.yaml` | Adds only the `kafka-exporter` scrape job (`host.docker.internal:9308`); 9101–9105/18080 and Alertmanager route unchanged | **Applied live** (monitoring rev 6); targets + route verified |
| `alerts/tier3-kafka-runtime.yaml` | New PrometheusRule (5 alerts); `alerts/k8s-fault-rules.yaml` untouched | **Applied live**; rules loaded `health=ok`; `KafkaExporterDown` and `KafkaConsumerGroupLagHigh` fired & resolved |
| `deploy/grafana/dashboards/edap-kafka-runtime.json` + `deploy/grafana/edap-kafka-runtime-dashboard.yaml` | New 5th Grafana board "EDAP - Kafka Runtime (Tier 3)" (23 panels) and its generated ConfigMap | **Live**: loaded in Grafana; real screenshot `docs/images/grafana-edap-kafka-runtime.png`; `build_dashboards.py --check` 5 in sync |
| `scripts/tier3-common.ps1`, `tier3-build-images.ps1`, `tier3-install-keda.ps1`, `tier3-deploy.ps1`, `tier3-lag-drill.ps1`, `tier3-alert-drill.ps1`, `tier3-screenshot.py`, `tier3_lag_load.py` | Build/install/deploy/drill/screenshot automation | **All executed successfully live** except `tier3-screenshot.py` (executed, `[ok]`) and `tier3-deploy.ps1` (executed with `-UpgradeMonitoring`, exit 0) |
| `.dockerignore` | Added `.edap/` (1.9 GB local Go cache) to the ignore list | Build context dropped from >400 MB to `1.06MB 0.2s` |
| `docs/tier3.md` | This file (architecture, runbook, evidence, gaps, cleanup) | Updated with live evidence |
| `scripts/tier3-screenshot.py` | Playwright capture for the Tier 3 board only (the 4-board set is untouched) | Executed live; wrote the screenshot |

No commits by the tier3 agent; root committed the deliverables in `06e85ba`.
`logs/tier3/` is gitignored and holds diagnostics, the
KEDA chart tgz, KEDA tars, rendered manifests, verification/evidence logs and
build/pull logs; scripts re-download/re-pull what they need.

### Verified live

Everything in [Live evidence](#live-evidence-2026-12-19) above, plus the
2026-12-18 recon: kind `aiops` nodes v1.37.0 Ready; kube-prometheus-stack 96.8.1;
Prometheus CR selectors (`serviceMonitorSelector={release: monitoring}`,
namespace selectors `{}`); `host.docker.internal` reachable from the Prometheus
pod; `danielqsj/kafka-exporter:v1.9.0` local image.

### Remaining gaps / not verified

- **Under-replicated / offline-partition alerts not fired live**: the dev broker
  is single-node RF=1, so `KafkaUnderReplicatedPartitions` and
  `KafkaTopicPartitionOffline` cannot be triggered without stopping the broker
  (they are loaded `health=ok` and reviewed, and the metric names/labels were
  confirmed live: `kafka_topic_partition_under_replicated_partition=0`,
  `kafka_topic_partition_leader=1`). `KafkaBrokerNoActiveBrokers` likewise needs
  a broker outage. The two exercised alerts are `KafkaExporterDown` and
  `KafkaConsumerGroupLagHigh`.
- **Tier 3 alerts route to Alertmanager's `null` receiver** (the webhook matcher
  is unchanged by design), so they fire in Prometheus/Alertmanager but do not
  reach the gateway or create incidents. Extending the matcher is a follow-up.
- **RAG is empty in kind**: `RAG_AUTO_INGEST=false`, no Chroma index/ONNX model
  in the image, `AGENT_RAG_ENABLED=false`, so `search_runbook` returns an empty
  result set and the agent runs without RAG. Enable after mounting an index
  and allowing the model download.
- **agent-consumer startup ordering**: it connects to MCP during startup and
  does not retry; it restarted twice before the MCP pod was ready and has been
  stable since. A startup probe/init wait or retry would remove the race.
- **Host + kind aggregators both consume the drill events** (groups `aggregator`
  and `aggregator-k8s`): both produced the same deterministic incident/action
  id for the drill fingerprint, and the executor's idempotency logged the second
  delivery as a duplicate (intended behaviour). This is a property of running
  the parallel kind deployment against the same `raw_events`, not a failure.
- **KEDA HPA shows `<unknown>/100` while the deployment is at 0 replicas**
  (external metric average is undefined with no pods; KEDA still activates on
  lag — proven by both drills). Cosmetic only.
- **PS 5.1 `kubectl patch -p '{...}'` quoting**: PowerShell strips the JSON
  quotes; `tier3-alert-drill.ps1` writes patch JSON to a file and uses
  `--patch-file`. Keep that pattern for any future patch scripts.
- **A 5th Grafana board** was added; `docs/grafana.md` (owned by the Grafana
  task) still lists 4 boards and calls broker panels pending T3, and
  `docs/roadmap.md` / `docs/architecture.md` / `README.md` still need the Tier 3
  tick. Left to the root/integrator.
- **`runbooks/`**: the Kafka runtime runbook is in this file (`runbooks/**` is
  outside this task's write scope); move it later.
- **`agent-k8s` / `aggregator-k8s` are extra groups** in the broker (76 vs 74);
  they are the kind deployments' groups and are expected. Old `eval-*` and
  `agent-verify-cli` groups remain in the broker with historical lag; the alert
  and board filters exclude them (`aggregator-k8s|agent-k8s|executor`).
- **KEDA 2.21.2 advertises "hasn't been tested on Kubernetes v1.37.0"** in the
  operator log (warning only); 0→3→0 and alert-driven scaling both worked.
- **TTL/cleanup**: the drill events (600 + 4000 + 20000) are in `raw_events`
  and the drill incidents/actions are in the topics/Postgres; they are harmless
  synthetic records with fingerprint `tier3-lag-drill` and are not removed.

---

## Architecture

```
                       kind cluster `aiops`                            Compose stack (host, Docker Desktop)
 ┌──────────────────────────────────────────────────────────┐      ┌──────────────────────────────────────────┐
 │ namespace: edap (Helm release `edap`)                    │      │  kafka (KRaft)  kafka:9092 (internal)     │
 │                                                          │      │    ├─ EXTERNAL localhost:29092 (host)     │
 │  edap-gateway :18000/:9101 ──┐                           │      │    └─ KIND host.docker.internal:29093 ◄───┼──┐
 │  edap-aggregator :9102 ◄─ KEDA ScaledObject (0..3)       │      │  redis :6380   postgres :5433             │
 │      group aggregator-k8s, REDIS_PREFIX edap-k8s         │      │  kafka-exporter :9308                     │
 │  edap-lag-exporter :9103 ──┐                             │      │  gateway :18000 (:9101), aggregator :9102 │
 │  edap-tool-service :50051/:9104 ──► Prometheus (in kind) │      │  lag-exporter :9103, fault-http :9105     │
 │  edap-executor :18070/:9106 ──► Postgres (host:5433)     │      │                                           │
 │  edap-fault-http :9105 (optional, mode ok)               │      └──────────────────────────────────────────┘
 │  edap-mcp :18065 ──► tool-service (gRPC)                 │                 ▲
 │  edap-agent-consumer (agent-k8s) ──► actions            │                 │ scrape (host.docker.internal:9308)
 │  edap-agent-api :18066                                   │      ┌──────────┴───────────────────────────────┐
 │  ServiceMonitors (release: monitoring) ──────────────────┼─────►│ monitoring: Prometheus/Alertmanager/Grafana │
 └──────────────────────────────────────────────────────────┘      └──────────────────────────────────────────┘
```

### Design decisions and why

- **KIND listener on Compose Kafka.** The existing `EXTERNAL` listener advertises
  `localhost:29092`; a kind pod resolves `localhost` to itself, so KEDA and the
  EDAP pods cannot use it. A third listener `KIND://:29093` advertised as
  `host.docker.internal:29093` is added in `deploy/compose.yml`; the
  `kafka-data` volume is preserved, so recreating the container loses no topic
  data or committed offsets (group offsets live in `__consumer_offsets`).
  `PLAINTEXT` (kafka:9092) stays the inter-broker/internal listener; the host
  `EXTERNAL` listener is untouched.
- **Separate consumer group and Redis prefix in kind.** The Compose aggregator
  keeps group `aggregator` and prefix `edap`; the kind aggregator uses
  `aggregator-k8s` and `edap-k8s`. This lets the kind deployment consume the
  same `raw_events` topic without stealing partitions from the host pipeline,
  colliding on `processed:`/`window:` keys, or changing the existing alert chain.
- **Kind gateway is parallel, not in the alert chain.** Alertmanager still posts
  to `host.docker.internal:18000` (Compose gateway); the Alertmanager route is
  intentionally unchanged. Pointing it at
  `http://edap-gateway.edap.svc.cluster.local:18000/webhook` is a one-line
  follow-up.
- **Kind executor joins the existing `executor` group** (Compose executor was
  not running during recon), so it starts from the host executor's committed
  offsets and does not replay old actions. `EXECUTOR_AUTO_APPROVE=false` keeps
  the approval policy unchanged.
- **Kind agent consumer uses group `agent-k8s` with `AGENT_AUTO_OFFSET_RESET=latest`**
  and `AGENT_RAG_ENABLED=false` so it does not replay the live `agent` group's
  incident backlog or call the LLM for old incidents; it only sees incidents
  produced after it starts. `mcp`/`api`/`consumer` read `TOOL_API_KEY` and
  `LLM_*` from the optional `edap-secrets` Secret created from the local `.env`
  by `scripts/tier3-deploy.ps1` (values never printed or committed).
- **Prometheus wiring: ServiceMonitors + one static target.** Kind services are
  scraped via ServiceMonitors in `edap` (the existing Prometheus selects
  `release: monitoring` in all namespaces); kafka-exporter runs in Compose and
  is one additional static target in `additionalScrapeConfigs`. The existing
  target list and Alertmanager config are unchanged.
- **KEDA ScaledObject** (`edap-aggregator`): `minReplicaCount: 0`,
  `maxReplicaCount: 3`, `pollingInterval: 10`, `cooldownPeriod: 30`,
  `lagThreshold: "100"`, `activationLagThreshold: "50"`, `topic: raw_events`,
  `consumerGroup: aggregator-k8s`, `offsetResetPolicy: earliest`,
  `version: "1.0.0"`. Desired replicas = `ceil(totalLag / 100)`, capped by
  `maxReplicaCount` and the 3 `raw_events` partitions. HPA's default 5-minute
  scale-down stabilisation is overridden to 0 so the drill's scale-down is
  observable. With `minReplicaCount: 0` the group must have committed offsets
  (the drill pre-seeds them with `kafka-consumer-groups.sh --reset-offsets
  --to-latest` while replicas are 0) — see the KEDA docs edge case for
  `minReplicaCount: 0` + no commits.

## Chart layout (`deploy/helm/edap`)

- `values.yaml` — external endpoints, images, per-component ports/env, KEDA
  thresholds, ServiceMonitor settings, resources.
- `templates/workloads-go.yaml` — gateway, aggregator, lag-exporter,
  tool-service, executor, optional fault-http (Deployments + Services).
- `templates/workloads-python.yaml` — MCP server, agent consumer, agent API.
- `templates/rbac.yaml` — read-only ServiceAccount/ClusterRole/ClusterRoleBinding
  for the tool-service (pods, pods/log, events, PVCs, services, nodes,
  deployments: get/list/watch).
- `templates/scaledobject.yaml` — KEDA ScaledObject for the aggregator.
- `templates/servicemonitors.yaml` — 5 ServiceMonitors (`release: monitoring`).
- `templates/configmap-migrations.yaml` + `files/migrations/001_init.sql` —
  executor schema; `tier3-deploy.ps1` re-copies the canonical
  `deploy/postgres/migrations/*.sql` before install.
- `templates/NOTES.txt`, `.helmignore`, `Chart.yaml`.

Component env (all from `values.yaml`): external Kafka
`host.docker.internal:29093`, Redis `host.docker.internal:6380`, Postgres
`postgres://edap:edap@host.docker.internal:5433/edap?sslmode=disable`;
tool-service uses the in-cluster Prometheus
`http://monitoring-kube-prometheus-prometheus.monitoring:9090` and
`ALLOWED_NAMESPACES=faults`.

## Kafka runtime monitoring

- **Exporter**: `kafka-exporter` Compose service (`danielqsj/kafka-exporter:v1.9.0`,
  `--kafka.server=kafka:9092 --web.listen-address=:9308`), read-only client on the
  internal listener; host port 9308. Prometheus job `kafka-exporter`,
  `host.docker.internal:9308`, 15s.
- **Alerts** (`alerts/tier3-kafka-runtime.yaml`, group `tier3-kafka-runtime`):

  | Alert | Expression | For | Notes |
  |---|---|---|---|
  | `KafkaExporterDown` | `up{job="kafka-exporter"} == 0` | 1m | deterministic drill: stop only the exporter container |
  | `KafkaBrokerNoActiveBrokers` | `min(kafka_brokers) < 1` | 1m | broker unreachable/down |
  | `KafkaUnderReplicatedPartitions` | `sum(kafka_topic_partition_under_replicated_partition) > 0` | 1m | cannot fire on single-broker RF=1 without a broker failure |
  | `KafkaTopicPartitionOffline` | `count(kafka_topic_partition_leader == -1) > 0` | 1m | no elected leader |
  | `KafkaConsumerGroupLagHigh` | `sum by (consumergroup) (kafka_consumergroup_lag{consumergroup=~"aggregator-k8s\|agent-k8s\|executor"}) > 150` | 30s | kind groups via kafka-exporter; does not duplicate `KubeKafkaConsumerLagFault` (host group `aggregator`, `edap_consumer_lag`, >100/30s) |

  **Routing**: these alert names are deliberately not added to the Alertmanager
  webhook matcher (the route is unchanged), so they land on the `null` receiver:
  they fire in Prometheus/Alertmanager but do not reach the gateway or create
  incidents. Extending the matcher is a follow-up, not part of Tier 3.
- **Grafana board**: `edap-kafka-runtime` — "EDAP - Kafka Runtime (Tier 3)",
  UID `edap-kafka-runtime`, 23 panels (4 rows, 8 stats, 10 timeseries, 1 text):
  broker/topic/partition health (brokers, topics, under-replicated, offline,
  exporter up, consumer groups), group lag & per-partition lag for
  `aggregator-k8s` (the KEDA input), members, partitions per topic, produce
  rate, ISR vs replicas, leader id, latest/oldest offsets, committed offsets,
  plus a reading guide. Provisioned as ConfigMap `edap-kafka-runtime-dashboard`
  by `deploy/grafana/build_dashboards.py`; apply with
  `kubectl apply -f deploy/grafana/edap-kafka-runtime-dashboard.yaml`.
- **Runbook** (the `runbooks/` directory is outside this task's write scope, so
  the alert runbook lives here; move it to `runbooks/kafka/` in a follow-up):
  - *KafkaConsumerGroupLagHigh*: read `kafka_consumergroup_lag` per partition
    (is one partition hot?), `kubectl -n edap get deploy edap-aggregator` and
    `kubectl -n edap get hpa keda-hpa-edap-aggregator`; check ScaledObject
    status/events and `kubectl -n keda logs deploy/keda-operator`; if replicas
    are at max, raise `maxReplicaCount` (or `lagThreshold`); check the
    aggregator logs for Redis/Kafka errors, `edap_aggregator_outcomes_total`
    and `dead_letter` growth (poison events retry then go to DLQ); confirm the
    consumer group has members; if the host Compose aggregator is also lagging,
    check Redis/Postgres health before scaling.
  - *KafkaBrokerNoActiveBrokers* / *KafkaTopicPartitionOffline*: `docker compose
    -f deploy/compose.yml ps kafka`, `docker logs edap-kafka` (KRaft quorum,
    listener config, disk), check `kafka_topic_partition_leader` per partition
    and `kafka_brokers`; do not restart mid-write without checking the log;
    after a broker restart, verify leaders return and lag drains.
  - *KafkaUnderReplicatedPartitions*: compare
    `kafka_topic_partition_in_sync_replica` with `kafka_topic_partition_replicas`;
    on the single-broker dev cluster this means the broker is down (RF=1); on a
    multi-broker deployment run `kafka-topics.sh --describe --under-replicated-partitions`
    and check disk/network/controller logs.
  - *KafkaExporterDown*: `docker ps` for `edap-kafka-exporter`, `curl
    http://127.0.0.1:9308/metrics`, Prometheus target page; restart the
    container (`docker compose -f deploy/compose.yml up -d kafka-exporter`);
    if the exporter cannot reach `kafka:9092`, fix the broker/network first
    (all broker alerts are blind while the exporter is down).

## Offline verification performed (2026-12-18/19)

```powershell
# chart validity
helm lint deploy/helm/edap                       # 1 chart(s) linted, 0 chart(s) failed
helm template edap deploy/helm/edap --namespace edap  # exit 0, 1463 lines, 26 resources
kubectl apply --dry-run=client --validate=false -f logs/tier3/edap-rendered.yaml
#   all objects "created (dry run)"; only ScaledObject fails because KEDA CRDs are
#   not installed yet (expected, proves the chart only needs KEDA installed first)
helm lint logs/tier3/keda-2.21.2.tgz -f deploy/helm/keda/values.yaml   # 0 failed
helm template keda logs/tier3/keda-2.21.2.tgz -n keda -f deploy/helm/keda/values.yaml
#   exit 0, 12784 lines: 3 Deployments (ghcr.io/kedacore/*:2.21.2, IfNotPresent), 6 CRDs
# compose
docker compose -f deploy/compose.yml config --quiet     # exit 0
# dashboard
.venv\Scripts\python.exe deploy\grafana\build_dashboards.py --check  # ok: 5 ConfigMaps in sync
# scripts
[Parser]::ParseFile(...) on scripts/tier3*.ps1          # 0 errors each
.venv\Scripts\python.exe -m py_compile scripts\tier3_lag_load.py   # exit 0
.venv\Scripts\python.exe scripts\tier3_lag_load.py --count 5 --dry-run  # event validates against schemas/event.json
```

YAML parse check (PyYAML) passed for `alerts/tier3-kafka-runtime.yaml`,
`deploy/helm/kube-prometheus-stack-values.yaml`, `deploy/compose.yml`,
`deploy/helm/keda/values.yaml`, `deploy/helm/edap/values.yaml`,
`deploy/grafana/edap-kafka-runtime-dashboard.yaml`.

2026-12-19 additions (all passed):

```powershell
# end-to-end image build + import into both nodes (exit 0)
./scripts/tier3-build-images.ps1                       # 6 Go + edap-python:tier3; ctr import to worker + control-plane
# KEDA via crane + ghcr.nju.edu.cn mirror (exit 0)
./scripts/tier3-install-keda.ps1 -ViaCrane             # crane pull -> /var/tmp -> ctr import -> retag ghcr.io -> helm install
helm list -n keda                                      # keda  keda  deployed  keda-2.21.2  2.21.2
kubectl -n keda get pods                               # operator / metrics-apiserver / admission-webhooks 1/1 Running
kubectl get crd | Select-String keda                   # 6 KEDA CRDs incl. scaledobjects.keda.sh
kubectl get apiservice v1beta1.external.metrics.k8s.io # AVAILABLE=True, keda/keda-operator-metrics-apiserver
# ScaledObject accepted by the live KEDA 2.21.2 admission webhook (server-side dry run, nothing created)
helm template edap deploy/helm/edap --namespace keda --show-only templates/scaledobject.yaml |
  kubectl apply --dry-run=server -f -                  # scaledobject.keda.sh/edap-aggregator created (server dry run)
```

Evidence files: `logs/tier3/build-all-20261219.log`,
`logs/tier3/keda-install-20261219b.log`, `logs/tier3/keda-verify-20261219.txt`.

## Environment findings and workarounds (updated 2026-12-19)

These cost most of the recon time. The environment is flaky enough that the
scripts encode the workarounds; read this before rerunning anything.

1. **Network path depends on the day.** 2026-12-18 the Windows system proxy
   `http://127.0.0.1:21882` (privoxy) worked for Docker Hub/ghcr.io/proxy.golang.org
   and timed out for `ghcr.nju.edu.cn`; direct egress was the opposite. On
   2026-12-19 the system proxy answered nothing (`curl -x ...` returned 000 in
   ~1 ms for every host), while direct egress from build/run containers worked
   for `goproxy.cn`, `ghcr.io`, `ghcr.m.daocloud.io`, `ghcr.dockerproxy.net`,
   PyPI. Docker Desktop's daemon registry traffic goes through its own proxy
   (`http.docker.internal:3128` -> system proxy), which is why `docker pull`
   stalled on 2026-12-19 while `docker run ... wget` worked.
2. **Docker Hub mirror is dead**: `docker.m.daocloud.io` (first in
   `daemon.json`) times out. Docker Hub pulls stall for minutes before falling
   through; an `alpine:3.21` pull did not finish in 60s. Do not edit
   `daemon.json`/restart Docker Desktop during a capture.
3. **A huge `vllm-openai` pull from another session** on 2026-12-18 saturated
   Docker's bandwidth for ~25 minutes; the lead killed it. Check `Get-CimInstance
   Win32_Process -Filter "Name='docker.exe'"` before starting heavy pulls.
4. **BuildKit + Go modules (changed between days).** 2026-12-18 the Dockerfile
   default `GOPROXY=https://goproxy.cn|...` hung and `proxy.golang.org` worked;
   2026-12-19 `proxy.golang.org` was refused/timed out and `goproxy.cn` answered
   in <1s. `scripts/tier3-build-images.ps1` now defaults to
   `-Goproxy https://goproxy.cn,direct` (comma: fall back only on 404/410).
   Do not rely on the Dockerfile's `|` default: a transient primary error falls
   through to the unreachable proxy and looks like a hang.
5. **Build context was 1.9 GB**: `.edap/` (local Go caches, gitignored) was not
   in `.dockerignore`; adding `.edap/` cut the context to `1.06MB 0.2s`.
6. **KEDA chart**: `helm repo add` is unreliable here; `https://kedacore.github.io/charts/index.yaml`
   and `keda-2.21.2.tgz` download fine with `Invoke-WebRequest`. The chart is
   at `logs/tier3/keda-2.21.2.tgz` (gitignored; script re-downloads).
7. **KEDA images: use `-ViaCrane` (proven).** On 2026-12-19 `docker pull
   ghcr.io/kedacore/keda:2.21.2` stalled twice for 10+ minutes (daemon proxy),
   and direct `crane pull` from ghcr.io was ~40 KB/s (17 MB in 8 min). The
   working path is `crane` inside a `golang:1.27-alpine` container (direct
   egress) pulling from the `ghcr.nju.edu.cn` mirror: the operator image
   finished in <80s; `ghcr.m.daocloud.io` and `ghcr.dockerproxy.net` also
   served the image but slower. `scripts/tier3-install-keda.ps1 -ViaCrane`
   installs `crane` into `logs/tier3/bin`, reuses tars
   `logs/tier3/keda-<name>-nju.tar`, imports them into each node from
   `/var/tmp`, retags `ghcr.nju.edu.cn/kedacore/<name>:2.21.2` ->
   `ghcr.io/kedacore/<name>:2.21.2` (what the chart references), then runs Helm.
   The default `docker pull` path is kept for when the daemon proxy works.
   Fallback if only the webhook image is unobtainable: `--set webhooks.enabled=false`.
8. **`/tmp` is a tmpfs in kind nodes**: `docker cp x aiops-worker:/tmp/x`
   exits 0 but the file is hidden from `docker exec` (tmpfs over the overlay),
   so `ctr images import` reports "no such file or directory". Copy to
   `/var/tmp` instead — `scripts/tier3-common.ps1` now does.
9. **Docker 29 `docker save` emits an OCI-layout archive** (`blobs/sha256/...`),
   not the legacy docker-save layout. `ctr images import --digests
   --snapshotter=overlayfs` accepts it (7 images import in ~9s per node).
   `kind load docker-image` is not used (it failed with "content digest not
   found" in `docs/kind-acceptance.md`); `docker cp` avoids the non-ASCII repo
   path going through cmd.exe stdin redirection.
10. **Windows PowerShell 5.1 + native stderr**: with
    `$ErrorActionPreference = 'Stop'`, `docker build`/`docker pull` progress on
    stderr becomes a terminating `NativeCommandError` even when the command
    succeeds. `scripts/tier3-common.ps1` uses `'Continue'` and every script
    checks `$LASTEXITCODE`/throws explicitly. (Also: `helm list -a` / `--all`
    are rejected by Helm 4.3.2; use `helm list -n <ns>`.)
11. **KEDA `watchNamespace: edap` fails before the `edap` namespace exists**:
    the chart then renders a Role/RoleBinding inside the watched namespace and
    Helm fails with `server-side apply failed for object edap/keda-operator ...
    RoleBinding: namespaces "edap" not found`; the operator also crash-loops
    waiting for that access. `deploy/helm/keda/values.yaml` therefore uses
    `watchNamespace: ""` (cluster-wide, KEDA default). Narrow it only after the
    `edap` namespace exists.
12. **`kafka-exporter` image** `danielqsj/kafka-exporter:v1.9.0` is already pulled
    locally (Docker Hub pull succeeded on 2026-12-18).

## Verified runbook (reference)

Preconditions: no eval capture running; Docker Desktop healthy; `kind` on PATH
(or `scripts/tier3-common.ps1` finds the winget path); `helm`/`kubectl` working;
`.env` present with `LLM_*`/`TOOL_API_KEY` if the kind agent should diagnose.

**Phase 1 — Kafka KIND listener + exporter — DONE 2026-12-19**

```powershell
# 1. sanity: current broker listeners (expect only PLAINTEXT + EXTERNAL)
docker inspect edap-kafka --format '{{range .Config.Env}}{{println .}}{{end}}' | Select-String 'KAFKA_LISTENERS|KAFKA_ADVERTISED'
# 2. recreate Kafka with the new compose file (kafka-data volume preserved); only kafka is recreated
docker compose -f deploy/compose.yml up -d kafka
docker compose -f deploy/compose.yml ps kafka          # healthy
docker compose -f deploy/compose.yml up kafka-init     # idempotent topic bootstrap; should list raw_events/incidents/actions/dead_letter
docker inspect edap-kafka --format '{{range .Config.Env}}{{println .}}{{end}}' | Select-String 'KIND'
# 3. start the exporter (new service; does not restart Kafka)
docker compose -f deploy/compose.yml up -d kafka-exporter
curl.exe -s http://127.0.0.1:9308/metrics | Select-String 'kafka_brokers|kafka_consumergroup_lag' | Select-Object -First 10
# 4. verify the host pipeline still works (gateway/aggregator/lag-exporter were untouched)
curl.exe -s http://127.0.0.1:9103/metrics | Select-String 'edap_consumer_lag'
```

Observed on 2026-12-19: only `edap-kafka` was recreated and was healthy again in 6s; 162 topics and the host aggregator's committed offsets were unchanged; the host aggregator reconnected within seconds. Both 29092 and 29093 were published; KEDA and every kind workload then connected through `host.docker.internal:29093`. The same risk note applies if you re-run it: verify `KAFKA_LISTENERS` includes `KIND://:29093`, `KAFKA_ADVERTISED_LISTENERS` includes `KIND://host.docker.internal:29093`, and port 29093 is published. If the broker fails to start, check `docker logs edap-kafka` (KRaft quorum / listener map); the data volume is intact.

**Phase 2 — images (Go + Python), import into both nodes — DONE 2026-12-19**

```powershell
$env:TMP = "I:\DATA\学习\个人项目\event-driven-agent\logs\tmp"; $env:TEMP = $env:TMP
./scripts/tier3-build-images.ps1                 # exit 0; 7 images built + imported to both nodes (see Progress above)
```

**Phase 3 — KEDA — DONE 2026-12-19**

```powershell
./scripts/tier3-install-keda.ps1 -ViaCrane       # crane + ghcr.nju.edu.cn mirror; chart downloaded if missing; helm install (ns keda)
# (the default docker-pull path stalled on 2026-12-19; see environment finding 7)
kubectl get crd scaledobjects.keda.sh; kubectl -n keda get pods   # all 3 pods 1/1 Running, CRDs present
```

Only if KEDA needs reinstalling: `helm uninstall keda -n keda` first (the
earlier failed attempt left the failed release; `helm uninstall` + fresh
install with `watchNamespace: ""` was clean).

**Phase 4 — monitoring upgrade, alerts, board, chart deploy — DONE 2026-12-19**

```powershell
# The monitoring upgrade rolls Prometheus/Alertmanager; run only when no capture is active.
./scripts/tier3-deploy.ps1 -UpgradeMonitoring
# (or split: helm upgrade monitoring logs/charts/kube-prometheus-stack-96.8.1.tgz -n monitoring -f deploy/helm/kube-prometheus-stack-values.yaml --wait, then ./scripts/tier3-deploy.ps1)
```

**Phase 5 — component verification — DONE 2026-12-19**

```powershell
kubectl -n edap get pods,svc,scaledobject,hpa,servicemonitor
kubectl -n edap logs deploy/edap-aggregator --tail=50        # Kafka connect to host.docker.internal:29093; group aggregator-k8s
kubectl -n edap logs deploy/edap-tool-service --tail=50      # in-cluster k8s + PROMETHEUS_URL
kubectl -n edap logs deploy/edap-executor --tail=50          # migrations + Postgres host.docker.internal:5433
kubectl -n edap logs deploy/edap-mcp --tail=50
# MCP tools/list (expect 6 tools)
kubectl -n edap port-forward svc/edap-mcp 18065:18065
curl.exe -s -X POST http://127.0.0.1:18065/mcp -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
# agent API (healthz; /diagnose needs LLM reachable from the pod)
kubectl -n edap port-forward svc/edap-agent-api 18066:18066
curl.exe -s http://127.0.0.1:18066/healthz
# gateway (parallel; port-forward then POST a sample Alertmanager payload or check /healthz)
kubectl -n edap port-forward svc/edap-gateway 18000:18000
# executor (approval API / audit; action state in Postgres)
kubectl -n edap port-forward svc/edap-executor 18070:18070
curl.exe -s http://127.0.0.1:18070/healthz; curl.exe -s "http://127.0.0.1:18070/audit?limit=5"
# Prometheus: targets/rules
kubectl -n monitoring port-forward svc/monitoring-kube-prometheus-prometheus 19090:9090
curl.exe -s "http://127.0.0.1:19090/api/v1/targets?state=active" | Select-String 'kafka-exporter|edap-'
curl.exe -s "http://127.0.0.1:19090/api/v1/rules" | Select-String 'tier3-kafka-runtime'
```

**Phase 6 — KEDA scale drill (0→3→0) — DONE 2026-12-19**

```powershell
./scripts/tier3-lag-drill.ps1 -Count 600   # verified: 0 -> 3 -> 0 (peak at t+11s, back to 0 at t+39s, lag 600)
# Script waits for 0 replicas, resets aggregator-k8s offsets to latest, produces 600
# single-fingerprint events, samples replicas/HPA/lag, and writes logs/tier3/keda-drill-*.log.
# Expected: 0 -> 3 -> 0; capture `kubectl -n edap get hpa keda-hpa-edap-aggregator -w`,
# `kubectl -n edap get deploy edap-aggregator -w`, and the kafka-exporter lag for the log.
```

If scale-up does not happen: `kubectl -n keda logs deploy/keda-operator` (Kafka metadata/version errors — try `keda.kafkaVersion=3.6.0` or `2.8.0` in values), `kubectl -n edap describe scaledobject edap-aggregator` (Ready/Active/Fallback conditions), confirm `kafka_consumergroup_lag{consumergroup="aggregator-k8s"}` is non-zero and that offsets were reset (lag 0 before the burst). If scale-down to 0 is slow, check the HPA `behavior.scaleDown` and `cooldownPeriod`.

**Phase 7 — alert drills — DONE 2026-12-19**

```powershell
./scripts/tier3-alert-drill.ps1 -Mode exporter-down     # deterministic: stop/start only edap-kafka-exporter, expect KafkaExporterDown firing then resolving
./scripts/tier3-alert-drill.ps1 -Mode lag -Count 20000   # verified: lag 19,718; pending 11:21:53; firing 11:22:23; restored 0/3 -> 3 replicas; resolved 11:22:54
# NOTE: 4,000 events drained in ~17s and only reached pending; use >= 16000-20000 so lag > 150 lasts past scrape+for:30s with the aggregator capped at 1 replica.
# view: http://127.0.0.1:19090/alerts  and  Alertmanager (port-forward 19093:9093)
# note: alerts go to the `null` receiver by design; they appear in Prometheus/Alertmanager but do NOT reach the gateway.
```

**Phase 8 — Grafana board + screenshot — DONE 2026-12-19**

```powershell
kubectl -n monitoring port-forward svc/monitoring-grafana 13000:80
$env:GRAFANA_PASSWORD = 'aiops'
$env:TMP = "I:\DATA\学习\个人项目\event-driven-agent\logs\tmp"; $env:TEMP = $env:TMP
# capture the new board (add it to a small tier3 screenshot script or pass the UID to an adapted copy of scripts/screenshot_boards.py)
# expected output: docs/images/grafana-edap-kafka-runtime.png
```

Result: all phases executed and verified on 2026-12-19; the real outputs are recorded in
[Live evidence](#live-evidence-2026-12-19) and `logs/tier3/final-evidence-20261219.txt`.

## Gaps and limitations

The honest remaining gaps are listed in [Remaining gaps / not verified](#remaining-gaps--not-verified).
Design/operational notes that are not gaps but are worth knowing:

- **Two aggregators, two consumer groups.** The Compose aggregator (group
  `aggregator`, prefix `edap`) and the kind aggregator (group `aggregator-k8s`,
  prefix `edap-k8s`) both consume `raw_events`. During a drill both emit the
  same deterministic incident id and the downstream action id is deterministic
  on the incident id, so the executor sees two deliveries and logs the second as
  a duplicate (`duplicate action delivery ignored`) — the intended idempotency
  behaviour. To run only the kind pipeline, stop the Compose aggregator.
- **Drill data is synthetic but schema-valid.** `scripts/tier3_lag_load.py`
  emits `source=tier3_lag_drill`, `type=consumer_lag`, one fingerprint
  (`tier3-lag-drill`) and unique event ids; the aggregator window suppresses all
  but the first per window, so a 20,000-event burst produces one incident per
  aggregator and one LLM call per incident (not 20,000).
- **Alert routing.** Tier 3 alerts are routed to Alertmanager's `null` receiver
  (the webhook matcher is unchanged so the existing `*Fault` alert chain is
  byte-identical). They fire in Prometheus and are active in Alertmanager, but
  do not reach the gateway or create incidents. Add the new alert names to the
  matcher if they should page/create incidents.
- **Broker-failure rules.** `KafkaUnderReplicatedPartitions`,
  `KafkaTopicPartitionOffline` and `KafkaBrokerNoActiveBrokers` are loaded and
  `health=ok`, and the underlying series were confirmed present/zero, but they
  were not triggered live because the dev broker is a single node with RF=1.
- **RAG / embeddings.** Not in the image; `search_runbook` returns an empty
  result set in kind. `AGENT_RAG_ENABLED=false` keeps the agent from relying on
  it. Mount an index/corpus and allow the ONNX model download to enable it.
- **Tool-service RBAC** is cluster-wide read-only (pods, pods/log, events, PVCs,
  services, nodes, deployments get/list/watch), narrowed at the application
  layer by `ALLOWED_NAMESPACES=faults`. For a shared cluster, replace it with a
  Role in `faults` plus a nodes reader.
- **KEDA idle HPA display.** When the aggregator is at 0 replicas, `kubectl get
  hpa` shows `TARGETS <unknown>/100` and `MINPODS 1` while `REPLICAS 0`; the
  external metric has no pods to average over. KEDA still deactivates and
  activates correctly (both drills prove it). KEDA 2.21.2 also prints
  "hasn't been tested on Kubernetes v1.37.0" as a warning only.
- **kind aggregator `kafkaVersion: "1.0.0"`** (Sarama protocol version) worked
  against Kafka 3.9: KEDA reported lag 600/19,718, activated and scaled to 3.
  `kafkaVersion` remains a value in case a future KEDA/Sarama needs a bump.
- **`agent-k8s` / `aggregator-k8s`** are extra consumer groups in the broker
  (76 now vs 74 before). Old `eval-*` and `agent-verify-cli` groups remain with
  historical lag; the Tier 3 alert and board group filters exclude them.
- **Follow-ups for the integrator:** tick the Tier 3 items in `docs/roadmap.md`;
  update `docs/grafana.md` (5 boards now, broker panels live), `docs/architecture.md`
  and `README.md` if desired; move the Kafka runtime runbook from this file to
  `runbooks/kafka/` (outside this task's write scope).
- **Screenshot requirements:** `scripts/tier3-screenshot.py` needs Playwright +
  Edge and a Grafana port-forward on 13000 (admin / `GRAFANA_PASSWORD`); it only
  captures the Tier 3 board, so the four existing board screenshots are untouched.

## Cleanup

As of 2026-12-19 ~11:25 UTC the Tier 3 stack is **installed and running**:
`edap` release (namespace `edap`, aggregator idle at 0 replicas), KEDA in `keda`,
monitoring revision 6 with the kafka-exporter target, the `tier3-kafka-runtime`
PrometheusRule, the `edap-kafka-runtime-dashboard` ConfigMap, the Compose
`KIND` listener + `edap-kafka-exporter` container, and the local `:tier3` images.
To remove it:

```powershell
# kind workloads (keeps monitoring and the rest of the cluster)
helm uninstall edap -n edap
kubectl delete namespace edap
# Tier 3 rules and board
kubectl delete -f alerts/tier3-kafka-runtime.yaml
kubectl delete -f deploy/grafana/edap-kafka-runtime-dashboard.yaml
# KEDA (installed 2026-12-19; only if you no longer want ScaledObjects).
# helm uninstall removes operator/metrics-apiserver/webhook but NOT the CRDs
# (they come from the chart's crds/ directory); delete them explicitly after
# removing any ScaledObjects if you want a clean uninstall.
helm uninstall keda -n keda
kubectl delete namespace keda
# only if you also want the CRDs gone:
# kubectl delete crd scaledobjects.keda.sh scaledjobs.keda.sh triggerauthentications.keda.sh clustertriggerauthentications.keda.sh cloudeventsources.eventing.keda.sh clustercloudeventsources.eventing.keda.sh
# Compose additions
docker compose -f deploy/compose.yml stop kafka-exporter
docker compose -f deploy/compose.yml rm -f kafka-exporter
```

To revert the monitoring change, restore `deploy/helm/kube-prometheus-stack-values.yaml`
(remove the `kafka-exporter` job) and re-run the Helm upgrade with the chart in
`logs/charts/kube-prometheus-stack-96.8.1.tgz`; this rolls Prometheus/Alertmanager.
To revert the Kafka listener, remove the `KIND` listener and the `29093` port
from `deploy/compose.yml` and `docker compose up -d kafka`. The `edap-secrets`
Secret is deleted with the `edap` namespace; the local `.env` is untouched.
Local images (`edap-*:tier3`, `edap-python:tier3`, KEDA images) and
`logs/tier3/*` are not cleaned up automatically.

## Key references

- Chart: `deploy/helm/edap/`, KEDA values: `deploy/helm/keda/values.yaml`
- Compose changes: `deploy/compose.yml` (KIND listener + `kafka-exporter`)
- Prometheus scrape change: `deploy/helm/kube-prometheus-stack-values.yaml` (`kafka-exporter` job only)
- Alerts: `alerts/tier3-kafka-runtime.yaml`; existing fault rules untouched: `alerts/k8s-fault-rules.yaml`
- Board: `deploy/grafana/dashboards/edap-kafka-runtime.json` + `deploy/grafana/edap-kafka-runtime-dashboard.yaml`
- Automation: `scripts/tier3-common.ps1`, `tier3-build-images.ps1`, `tier3-install-keda.ps1`, `tier3-deploy.ps1`, `tier3-lag-drill.ps1`, `tier3-alert-drill.ps1`, `tier3-screenshot.py`, `tier3_lag_load.py`
- Screenshot: [`docs/images/grafana-edap-kafka-runtime.png`](images/grafana-edap-kafka-runtime.png)
- Evidence (gitignored `logs/tier3/`): `final-evidence-20261219.txt`, `keda-drill-20261219-110929.log`, `keda-drill-evidence.txt`, `alert-drill-exporter-down-20261219-111045.log`, `alert-drill-lag-20261219-111307.log`, `alert-drill-lag-console.log`, `monitoring-pre-upgrade.txt`, `monitoring-post-upgrade.txt`, `pre-kafka-recreate.txt`, `kafka-recreate.txt`, `agent-diagnose.json`, `keda-verify-20261219.txt`
- Prior context: `docs/kind-acceptance.md`, `docs/grafana.md`, `docs/architecture.md`, `deploy/helm/kube-prometheus-stack-values.yaml`
