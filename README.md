# Event-Driven AIOps Agent Platform (EDAP)

> Repository: <https://github.com/BOSS-Dominic/Event-Driven-Agent>

![EDAP live Grafana dashboard](docs/images/grafana-edap-pipeline.png)

*Live Grafana dashboard of the EDAP event pipeline — real Prometheus scrapes of the Go services (`:9101`/`:9102`/`:9103`) after real Kubernetes faults were delivered through Alertmanager. The board definition is in [deploy/grafana/dashboards/edap-pipeline.json](deploy/grafana/dashboards/edap-pipeline.json).*

![EDAP architecture](docs/images/architecture.svg)

*Architecture at a glance — green = implemented and verified, blue = Day 3 in progress, dashed = planned. Regenerate with `python scripts/render_architecture.py`.*

An event-driven agent orchestration prototype for observability work:

```
Alertmanager / fault injection
        -> Kafka (raw_events)
        -> Go gateway -> Go aggregator (idempotency, 5-minute window dedupe, retry, DLQ)
        -> Kafka (incidents)
        -> Python LangGraph agent (RAG + MCP tools + guardrails)      [Day 3+]
        -> Kafka (actions) -> Go executor (approval + audit)          [Day 5+]
```

**No mock data in the final path**: Kubernetes faults are real faults in a kind cluster (verified end-to-end on 2026-12-18), metrics come from Prometheus/kube-state-metrics, and the knowledge base uses real runbooks/benchmark notes. Unit tests use stubs; demo/eval do not.

## Current status

Implemented and verified locally on 2026-12-18 (see [docs/day2-acceptance.md](docs/day2-acceptance.md) and [docs/kind-acceptance.md](docs/kind-acceptance.md)):

- **Go gateway** (`cmd/gateway`): Alertmanager webhook -> deterministic normalized events -> Kafka `raw_events`. Returns 503 when the broker write fails so Alertmanager retries; `event_id` is deterministic on the alert so retries are safe.
- **Go aggregator** (`cmd/aggregator`): manual offset commit, Redis idempotency per `event_id`, 5-minute fingerprint window suppression, bounded retries with exponential backoff, `dead_letter` topic, incident emission into `incidents`.
- **Docker Compose stack**: Kafka (KRaft, single node, 3 partitions on event topics), Redis, one-shot topic bootstrap, gateway and aggregator images.
- **Lag exporter** (`cmd/lag-exporter`): a separate stateless process that polls the Kafka consumer-group lag through the admin API and exposes it on `:9103`. It stays up when the aggregator is down, which is exactly when lag matters most.
- **Prometheus metrics** on `:9101` (gateway), `:9102` (aggregator) and `:9103` (lag exporter).
- **Unit tests** for alert parsing, idempotency/window logic, retries, DLQ, Redis markers, the webhook handler and the manual-commit consume loop/commit retries.
- **Kubernetes manifests** for the real alert source: PVC Pending fault added (5 K8s faults + PVC), alert rules for all six plus consumer lag, and Helm values that point Alertmanager at the gateway.
- **Real kind alert chain** (verified 2026-12-18): kind v1.37.0 + kube-prometheus-stack + kube-state-metrics; real `faults/` manifests produced firing `KubePodPendingFault`, `KubePVCPendingFault` and `KubePodImagePullFault` alerts, which Alertmanager delivered to the gateway and the aggregator turned into the matching `pod_pending` / `pvc_pending` / `image_pull_backoff` incidents in Kafka. Details and caveats: [docs/kind-acceptance.md](docs/kind-acceptance.md).
- **Go gRPC tool service** (`cmd/tool-service`): read-only Prometheus/Kubernetes/capacity tools behind Protobuf; auth, namespace allowlist, rate limiting, timeouts and audit logging interceptors. Unit-tested and exercised against the live kind Prometheus/Kubernetes API.
- **Python tool layer** (`python/src/edap`): typed gRPC client + FastMCP server exposing `query_metrics`, `k8s_describe`, `k8s_logs`, `k8s_events`, `calculate_capacity`. Live MCP → gRPC checks passed on 2026-12-18 (see [docs/mcp-acceptance.md](docs/mcp-acceptance.md)).
- **Diagnosis agent + FastAPI + Kafka consumer (Day 3, code complete)**: LangGraph `agent → tools → finalize` loop using the MCP tools, Pydantic `Diagnosis` output with mandatory evidence, guardrails (tool allowlist, step budget, tool-result truncation, approval forcing), `GET /healthz` / `POST /diagnose`, and a manual-commit `incidents → agent → actions` consumer with deterministic `action_id` and retry/re-seek. Unit-tested with a deterministic fake LLM; the Kafka plumbing was smoke-tested against the real Compose broker with a scripted agent. The live LLM run needs `LLM_API_KEY` / `LLM_MODEL` (see [docs/agent-progress.md](docs/agent-progress.md)). 23 Python tests pass (20 unit + 3 live MCP integration). RAG search tool and executor are next.
- **Grafana pipeline dashboard** (preview): "EDAP - Event Pipeline" loaded from a ConfigMap with live gateway/aggregator/lag metrics; screenshot at the top of this README. The full four-board set is a Day 5 item.

Day 3 is in progress: the Go gRPC tool service, Python client and FastMCP server are implemented and verified live against kind/Prometheus; the LangGraph agent + FastAPI surface + Kafka `incidents → actions` consumer are implemented and unit-tested with a fake LLM (Kafka plumbing smoke-tested against the real broker). Next: live LLM run (needs an API key/endpoint) and the RAG search tool. The Go module path matches the GitHub repository.

The expanded plan is in [docs/roadmap.md](docs/roadmap.md). In short: the **core full version** (Go gRPC tool service behind MCP, Python LangGraph agent, real Prometheus/K8s tools, guardrails, RAG over real runbooks, Go executor with approval/audit, `capacity_plan`, vLLM metrics, 16×3×4 evaluation, reliability tests, Grafana, demo/resume) is frozen on 2026-12-24; **Tier 2** adds Postgres, Qdrant, RAGAS, OpenTelemetry tracing, Makefile/CI and k6 load tests by 2026-12-27; **Tier 3 prioritizes Helm + KEDA and Kafka runtime monitoring** (committed, 2026-12-28–29). Flink, Spark, Hadoop, Temporal, Kafka EOS/Schema Registry and the Streamlit console are documented as unscheduled Tier 4 candidates. The 16 scenarios / 192 runs count is unchanged.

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
`k8s_events`, `calculate_capacity`. The tool-service logs one audit record per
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
Pydantic-validated `Diagnosis` (status, root cause, confidence, evidence,
proposed actions, approval flag).

To run the event-driven consumer instead of the HTTP API (group `agent`,
manual offset commit, deterministic `action_id`; message contract in
[schemas/action.json](schemas/action.json)):

```bash
export KAFKA_BOOTSTRAP=localhost:29092
python -m edap.consumer
```

The consumer commits only after the action is produced; agent failures re-seek
and retry, and poison incidents are logged and skipped. Its Kafka plumbing was
smoke-tested against the real Compose broker with a scripted agent; there is no
live LLM verification yet in this repo (test doubles only), and the no-mock
rule applies to demo/eval numbers.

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

### Grafana (live pipeline dashboard)

The dashboard JSON is in `deploy/grafana/dashboards/edap-pipeline.json` and is
provisioned through a ConfigMap that the Grafana sidecar watches:

```bash
kubectl apply -f deploy/grafana/edap-pipeline-dashboard.yaml
kubectl -n monitoring port-forward svc/monitoring-grafana 3000:80
# open http://localhost:3000, login admin / aiops (local Helm values)
# dashboard: "EDAP - Event Pipeline"
```

The screenshot at the top of this README was captured from that dashboard with
`scripts/screenshot_grafana.py` while the real kind alerts were flowing. The
dashboard queries filter by `instance="host.docker.internal:9101|9102|9103"`
because every Go service exposes the shared metric registry.

## Real Kubernetes alert path (verified on kind)

The chain was verified end-to-end on 2026-12-18: real `faults/` manifests ->
kube-state-metrics -> Prometheus alert rules -> Alertmanager -> gateway -> Kafka
-> aggregator -> `incidents`. Verified fault types: `pod_pending` (CPU and
selector variants), `pvc_pending`, `image_pull_backoff`. See
[docs/kind-acceptance.md](docs/kind-acceptance.md) for outputs, the local image
override caveat and the issues hit along the way.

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
│   └── lag-exporter/         consumer-group lag metrics (separate from the consumer)
├── internal/
│   ├── aggregate/            idempotency, window, retry, DLQ processor
│   ├── broker/               kafka-go producer/reader wrappers
│   ├── config/               environment helpers
│   ├── gateway/              webhook HTTP handler
│   ├── lag/                  consumer lag poller (kadm)
│   ├── metrics/              Prometheus registry and metrics
│   ├── model/                event/incident/dead-letter contracts + Alertmanager parsing
│   ├── toolservice/          gRPC tool implementation (prometheus, k8s, capacity, interceptors)
│   └── store/                Redis idempotency/window markers
├── proto/edap/tools/v1/      gRPC/Protobuf contract for the Python MCP server
├── gen/go/                   generated Go gRPC stubs
├── python/                   FastMCP tool server, gRPC client, LangGraph agent, FastAPI, Kafka consumer
├── schemas/                  JSON schema for the `actions` message
├── alerts/                   PrometheusRule manifests
├── deploy/                   Compose, Dockerfile, Helm values, kind config, Grafana dashboards/ConfigMap
├── docs/                     architecture, roadmap, acceptance records, images
├── faults/                   real Kubernetes fault manifests
├── schemas/                  event, incident, dead-letter JSON Schemas
└── scripts/                  architecture/Grafana screenshot helpers, temporary webhook sink, examples
```

## Non-goals (for this sprint)

- No multi-tenant/multi-team platform claims yet.
- No Hadoop and no Flink in the core path; Flink is an unscheduled Tier 4 candidate.
- No production write actions (only approval-gated simulated execution).
- No large frontend; a small Streamlit approval console is an unscheduled Tier 4 candidate.
- No fake tool data in the final demo/evaluation; unit tests may use stubs.
