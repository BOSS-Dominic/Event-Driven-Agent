# OpenTelemetry tracing (Tier 2, final item)

End-to-end distributed tracing across the Go and Python halves of EDAP, with
W3C Trace Context carried in **real Kafka record headers** and exported over
OTLP to a local **Grafana Tempo**, queried through the kind Grafana.

Status: **verified live** on 2026-12-19 — one trace id contains spans from
`edap-gateway`, `edap-aggregator`, `edap-consumer` (agent + all tool calls) and
`edap-executor`, linked parent → child across three Kafka hops. See
[Evidence](#evidence). Tracing is opt-in and a strict no-op when the OTLP
endpoint is unset.

## At a glance

| Piece | Where | Notes |
| --- | --- | --- |
| Trace backend | `deploy/tempo/tempo.yaml`, Compose service `tempo` | Grafana Tempo **2.7.2** (pinned; `latest` is Tempo 3.x), HTTP `:3200`, OTLP gRPC `:4317`, OTLP HTTP `:4318`, volume `tempo-data` |
| Grafana datasource | `deploy/grafana/tempo-datasource.yaml` (ConfigMap, `grafana_datasource: "1"`) | uid `tempo`, `http://host.docker.internal:3200`; the Helm-managed Prometheus/Alertmanager ConfigMap is untouched |
| Grafana board | `deploy/grafana/edap-tracing-dashboard.yaml` (ConfigMap) + `deploy/grafana/dashboards/edap-tracing.json` | uid `edap-tracing`: Tempo TraceQL table + verified trace ids / Explore instructions |
| Go telemetry | `internal/telemetry/` | `Init` (OTLP/gRPC), W3C propagator, Kafka header carrier, HTTP server middleware, producer/consumer span helpers |
| Go brokers/consumers | `internal/broker/kafka.go`, `cmd/gateway/main.go`, `cmd/aggregator/main.go`, `cmd/executor/main.go` | producer span + traceparent injection; consumer spans from record headers |
| Python telemetry | `python/src/edap/telemetry.py` | opt-in OTLP/gRPC setup, W3C extract/inject for Kafka headers/HTTP/gRPC metadata, span helpers |
| Python services | `consumer.py`, `agent.py`, `api.py`, `toolclient.py` | consumer/producer spans, `agent.diagnose` + `tool *` spans, API server span, gRPC client spans |
| Evidence | `eval/results/otel-evidence.json`, `logs/otel/`, `scripts/otel-evidence.py` | collected from the live Tempo API + Grafana |

## Trace model

Each hop creates a span and propagates its `SpanContext` to the next hop in the
record's Kafka headers. The verified chain for the real alert is:

```
edap-gateway   POST /webhook                         (SERVER, root when no traceparent)
 └─ kafka.produce raw_events                          (PRODUCER)  --traceparent--> raw_events headers
     └─ edap-aggregator kafka.consume raw_events      (CONSUMER)
         └─ kafka.produce incidents                   (PRODUCER)  --traceparent--> incidents headers
             └─ edap-consumer kafka.consume incidents (CONSUMER)
                 ├─ agent.diagnose                    (INTERNAL, attributes + status)
                 │   ├─ tool query_metrics            (CLIENT, one per MCP tool call)
                 │   ├─ tool search_runbook
                 │   ├─ tool k8s_describe
                 │   └─ tool k8s_events
                 └─ kafka.produce actions             (PRODUCER)  --traceparent--> actions headers
                     └─ edap-executor kafka.consume actions (CONSUMER)
```

Additional roots:

- `edap-executor POST /actions/{action_id}/approve` (SERVER) — approve/reject
  HTTP API; the simulated execution runs inside this span. An incoming
  `traceparent` is honoured as the parent.
- `edap-api POST /diagnose` (SERVER) → FastAPI's own `fastapi.endpoint` →
  `agent.diagnose` → `tool *`. FastAPI 0.162 emits its native `fastapi.*` spans
  automatically once a tracer provider is installed; our ASGI middleware adds
  the `POST /diagnose` server span. Both are children of the incoming
  traceparent when one is supplied.
- `edap-consumer kafka.consume incidents` without an upstream traceparent
  (e.g. an incident produced before instrumentation) starts its own trace.

Naming rules: `kafka.produce <topic>` / `kafka.consume <topic>` for messaging;
`agent.diagnose` and `tool <name>` for the Python agent; `grpc.toolservice.<RPC>`
for ToolService client calls; HTTP spans use `METHOD <low-cardinality route>`
(`POST /webhook`, `POST /diagnose`, `POST /actions/{action_id}/approve`).

## W3C trace context on the wire (Kafka record headers)

`traceparent` / `tracestate` / `baggage` travel in **Kafka record headers**,
not in the event/business JSON. The event JSON's `trace_id` field remains the
deterministic event id it always was and is unrelated to the OpenTelemetry
trace id.

- Go: `internal/telemetry` implements a `propagation.TextMapCarrier` over
  `[]kafka.Header`. `broker.Producer.Produce` calls
  `telemetry.StartProducerSpan(ctx, topic)`, which starts a producer span and
  injects `traceparent` into the record headers; `StartConsumerSpan` extracts
  the incoming `traceparent` and parents the consumer span to it.
- Python: `telemetry.extract_kafka_context(record.headers)` (aiokafka
  `[(key, bytes), ...]`) and `telemetry.inject_kafka_headers()` (passed to
  `AIOKafkaProducer.send_and_wait(headers=...)`).

Raw evidence captured with `kafka-console-consumer.sh --property print.headers=true`
for trace `0e1c36755061a972c04144d9e744f8e0` (saved in
`logs/otel/kafka-record-headers.txt`):

```
raw_events partition=2 offset=9345  content-type:application/json,traceparent:00-0e1c36755061a972c04144d9e744f8e0-a6a575ca64bf75bc-01
incidents  partition=2 offset=1051  content-type:application/json,traceparent:00-0e1c36755061a972c04144d9e744f8e0-f0b342cf45fc9f60-01
actions    partition=1 offset=7     traceparent:00-0e1c36755061a972c04144d9e744f8e0-2897a61e32271b2c-01
```

The span ids in those headers are exactly the producer spans in Tempo:
`a6a575ca64bf75bc` = gateway `kafka.produce raw_events`,
`f0b342cf45fc9f60` = aggregator `kafka.produce incidents`,
`2897a61e32271b2c` = consumer `kafka.produce actions`. The next hop's parent
span id equals the previous hop's producer span id (see the trace table below).

## Environment variables

All standard OpenTelemetry names; the same values work for Go and Python.

| Variable | Meaning |
| --- | --- |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | OTLP/gRPC endpoint, e.g. `http://tempo:4317` (Compose) or `http://127.0.0.1:4317` (host). Unset/empty ⇒ **tracing disabled (no-op)**. `http://`/`grpc://` ⇒ insecure, `https://`/`grpcs://` ⇒ TLS. |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | Optional traces-specific override of the above (standard precedence). |
| `OTEL_SERVICE_NAME` | `service.name` resource attribute; defaults to `edap-gateway`, `edap-aggregator`, `edap-executor`, `edap-consumer`, `edap-api`, `edap-mcp`. |
| `OTEL_SDK_DISABLED` | `true`/`1` forces the no-op path even if an endpoint is set. |
| `DEPLOY_ENV` | `deployment.environment.name` attribute; default `local`. |
| `AGENT_GROUP_ID` | Python consumer group; the verification run used `agent-otel` (see [Limitations](#limitations-and-gaps)). |
| `AGENT_AUTO_OFFSET_RESET` | `latest` for the verification consumer so it does not replay the historical backlog. |

No-op guarantee: when `OTEL_EXPORTER_OTLP_ENDPOINT` and
`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` are both unset (or `OTEL_SDK_DISABLED=true`)
`Init`/`setup_telemetry` does not create an exporter, set no global
tracer provider/propagator, injects no headers, and returns a no-op shutdown.
Go unit tests exercise `Init`, the Kafka header helpers and the HTTP middleware
in the disabled state; the existing `cmd/aggregator` and `cmd/executor` consume
tests run the real consume loops with tracing disabled. Python tests
`test_tracing_is_noop_without_endpoint` and `test_sdk_disabled_env_wins` cover
the same. Services also never refuse to start when the endpoint is malformed:
the error is logged, tracing stays off, traffic continues.

## Run and rebuild

Prerequisites: Docker Desktop, the Compose stack, kind `monitoring` with the
Grafana port-forward (`:13000`, `admin`/`aiops`), Prometheus `:19090`,
host `tool-service` (`:50051`) and MCP (`:18065`), and the LLM config in `.env`
(never printed).

```powershell
# 1. Tempo (pulled via docker.1ms.run, retagged grafana/tempo:2.7.2)
docker compose -f deploy/compose.yml up -d tempo

# 2. Rebuild + restart the instrumented Go services (compose.yml passes
#    OTEL_EXPORTER_OTLP_ENDPOINT=http://tempo:4317 and OTEL_SERVICE_NAME)
docker compose -f deploy/compose.yml build gateway aggregator executor
docker compose -f deploy/compose.yml up -d --force-recreate gateway aggregator executor

# 3. Grafana: Tempo datasource + tracing dashboard (additive ConfigMaps)
kubectl apply -f deploy/grafana/tempo-datasource.yaml
kubectl apply -f deploy/grafana/edap-tracing-dashboard.yaml
# verify (should print status OK):
curl.exe -s -u admin:aiops http://127.0.0.1:13000/api/datasources/uid/tempo/health

# 4. Python consumer + agent API with tracing enabled. The existing `agent`
#    group has a large historical backlog, so the verification consumer uses a
#    dedicated group at `latest` (it only handles newly produced incidents).
$env:OTEL_EXPORTER_OTLP_ENDPOINT = 'http://127.0.0.1:4317'
$env:OTEL_EXPORTER_OTLP_INSECURE  = 'true'
$env:AGENT_GROUP_ID = 'agent-otel'
$env:AGENT_AUTO_OFFSET_RESET = 'latest'
$env:OTEL_SERVICE_NAME = 'edap-consumer'
Start-Process .venv\Scripts\python.exe -ArgumentList '-m','edap.consumer' `
  -RedirectStandardOutput logs/otel/consumer-otel.log -RedirectStandardError logs/otel/consumer-otel.err.log
$env:OTEL_SERVICE_NAME = 'edap-api'
Start-Process .venv\Scripts\python.exe -ArgumentList '-m','edap.api' `
  -RedirectStandardOutput logs/otel/api.log -RedirectStandardError logs/otel/api.err.log
# without the OTEL_* vars the same two commands run with tracing disabled.

# 5. Trigger a real incident (real alert -> gateway -> aggregator -> agent -> executor)
kubectl apply -f faults/01-pending-cpu.yaml
# ... wait for the alert / consumer action / executor ingest, then:
kubectl delete -f faults/01-pending-cpu.yaml

# 6. Collect evidence from the live Tempo + Grafana into eval/results/otel-evidence.json
.venv\Scripts\python.exe scripts/otel-evidence.py
```

Query commands used in the evidence:

```powershell
# trace by id (full 32-hex id)
curl.exe -s http://127.0.0.1:3200/api/traces/0e1c36755061a972c04144d9e744f8e0
# recent gateway roots
curl.exe -s 'http://127.0.0.1:3200/api/search?limit=10&tags=service.name%3Dedap-gateway'
# Grafana datasource proxy (same Tempo search through Grafana)
curl.exe -s -u admin:aiops 'http://127.0.0.1:13000/api/datasources/proxy/uid/tempo/api/search?limit=5'
# Grafana TraceQL through the Tempo datasource
curl.exe -s -u admin:aiops -H 'Content-Type: application/json' -X POST http://127.0.0.1:13000/api/ds/query `
  -d '{\"queries\":[{\"refId\":\"A\",\"datasource\":{\"type\":\"tempo\",\"uid\":\"tempo\"},\"queryType\":\"traceql\",\"query\":\"{resource.service.name=~\\\"edap-.*\\\"}\",\"limit\":10,\"tableType\":\"traces\"}],\"from\":\"now-1h\",\"to\":\"now\"}'
# raw Kafka record headers for one message
docker exec edap-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 `
  --topic actions --partition 1 --offset 7 --max-messages 1 --property print.headers=true `
  --property print.key=false --property print.value=false
```

## Evidence

All evidence below was collected live on 2026-12-19 from Tempo `:3200` and
Grafana `:13000`, after the real `pending-cpu` fault fired. Full data:
`eval/results/otel-evidence.json`; raw Tempo payloads:
`logs/otel/tempo-trace-*.json` and `logs/otel/trace-*.json`; Kafka header
capture: `logs/otel/kafka-record-headers.txt`; collection log:
`logs/otel/evidence-collect.log`.

### 1. Full pipeline — real pending-cpu alert (gateway-created trace)

Trace id **`0e1c36755061a972c04144d9e744f8e0`** — 17 spans, 4 services.
(Some Tempo search views drop the leading `0`; the trace API and Kafka headers
carry the full 32-hex id.)

| Service | Span | Span id | Parent span id | Duration | Kind |
| --- | --- | --- | --- | --- | --- |
| `edap-gateway` | `POST /webhook` | `d8044834872ca837` | — (root) | 14.75 ms | SERVER |
| `edap-gateway` | `kafka.produce raw_events` | `a6a575ca64bf75bc` | `d8044834872ca837` | 14.32 ms | PRODUCER |
| `edap-aggregator` | `kafka.consume raw_events` | `db162b88b1c819a0` | `a6a575ca64bf75bc` | 16.14 ms | CONSUMER |
| `edap-aggregator` | `kafka.produce incidents` | `f0b342cf45fc9f60` | `db162b88b1c819a0` | 13.76 ms | PRODUCER |
| `edap-consumer` | `kafka.consume incidents` | `b764e9ef7aa30116` | `f0b342cf45fc9f60` | 9811.78 ms | CONSUMER |
| `edap-consumer` | `agent.diagnose` | `ad7a4b6480855fec` | `b764e9ef7aa30116` | 9804.61 ms | INTERNAL |
| `edap-consumer` | 9 `tool *` spans: 6× `query_metrics`, `search_runbook`, `k8s_describe`, `k8s_events` | — | `ad7a4b6480855fec` | 30–494 ms | CLIENT |
| `edap-consumer` | `kafka.produce actions` | `2897a61e32271b2c` | `b764e9ef7aa30116` | 3.25 ms | PRODUCER |
| `edap-executor` | `kafka.consume actions` | `944b4d0d9ebe1110` | `2897a61e32271b2c` | 1.51 ms | CONSUMER |

The diagnosis was a real, successful one (`agent.diagnose` attributes):
`edap.diagnosis.status=diagnosed`, `severity=P2`, `confidence=0.95`,
`evidence_count=10`, `actions_count=2`, `steps=5`, `tool_calls=9`,
`tools=[k8s_describe, k8s_events, query_metrics, search_runbook]`,
`gen_ai.request.model=deepseek-chat`, `edap.prompt_version=2026-12-19.1`,
`edap.incident_id=b31f35ab-bf52-5c25-9591-cfe2874c694a`.

The action was persisted by the normal executor as `pending_approval` and then
approved + simulated-executed through the executor HTTP API (see trace 2);
`executor_actions` shows `state=executed`, `decided_by=otel-verifier`,
`executed_at` set, and the audit trail records the decision.

### 2. Known W3C `traceparent` — webhook + executor approve

Trace id **`4bf92f3577b34da6a3ce929d0e0e4736`**, remote parent span
`00f067aa0ba902b7` (the W3C spec example trace id).

- `POST /webhook` with header
  `traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01` and a
  duplicate of the fired alert → `202 {"accepted":1,"ignored":0}`.
  - `edap-gateway POST /webhook` `93d96697…` parent `00f067aa0ba902b7`
  - `edap-gateway kafka.produce raw_events` `33393863…` parent `93d96697…`
  - `edap-aggregator kafka.consume raw_events` `23212949…` parent `33393863…`
  - no incident was produced (duplicate/suppressed), as expected.
- `POST /actions/ef9d1e09-baf0-5563-98cd-7f514d3450a8/approve` with the same
  `traceparent` → `edap-executor POST /actions/{action_id}/approve`
  (`62ee2a599195e23e`, parent `00f067aa0ba902b7`, HTTP 200, 4.62 ms) →
  `state=executed`, `execution.simulated=true`.
  - The first attempt (`1a976850474efee7`, HTTP 400) was a malformed-body probe;
    it is also in the trace and proves span status/attributes for non-2xx.

This proves the gateway extracts an inbound `traceparent` instead of always
starting a new trace, and that the executor HTTP API honours it too.

### 3. Agent API diagnosis with known `traceparent`

Trace id **`5b8efff798038103d269b633813fc60c`**, remote parent
`eee19b7ec3c1b174`; `POST http://127.0.0.1:18066/diagnose` returned
`status=diagnosed severity=P2 steps=6 tools=12 evidence=10 actions=3` in
~14 s. Spans (18): `edap-api POST /diagnose` (our middleware), FastAPI native
`fastapi.endpoint` / `fastapi.dependencies` / `fastapi.serialization`,
`agent.diagnose`, and 12 `tool *` spans as children of `agent.diagnose`.

### 4. Consumer → executor replay trace

Trace **`a1bab42a49f845197e69e123b3cb5e5d`** (incident produced before the
aggregator restarted, so no upstream traceparent): `kafka.consume incidents`
(root) → `agent.diagnose` → 15 tool spans → `kafka.produce actions` →
`edap-executor kafka.consume actions`. Shows the Python→Go hop works even when
the trace starts mid-pipeline.

### 5. gRPC client span — ToolServiceClient smoke

Trace **`c4f1a2b3d4e5f60718293a4b5c6d7e8f`**, remote parent `2233445566778899`,
from `scripts/otel-grpc-smoke.py` (reads `TOOL_SERVICE_ADDR`/`TOOL_API_KEY`
from `.env`, never prints them):

- `edap-toolclient grpc.smoke.ToolServiceClient` (CLIENT, parent `22334455…`)
  → `edap-toolclient grpc.toolservice.CalculateCapacity` (CLIENT, parent =
  smoke span), `rpc.system=grpc`, `rpc.service=edap.tools.v1.ToolService`,
  `rpc.grpc.status_code=0`; RPC returned `recommended_replicas=3`.
- The traceparent from the active span is injected into the gRPC metadata
  (`telemetry.inject_carrier()` in `ToolServiceClient._call`). The Go
  tool-service (`cmd/tool-service`, outside the write scope) does not emit
  server spans yet, so only the client side is visible.

### 6. Grafana

- Datasource: `GET /api/datasources` includes
  `{uid: "tempo", name: "Tempo", type: "tempo", url: "http://host.docker.internal:3200", readOnly: false}`.
  `GET /api/datasources/uid/tempo/health` →
  `{"message":"Data source is working","status":"OK"}`.
- Through Grafana: `GET /api/datasources/proxy/uid/tempo/api/search?limit=5` →
  `200` with traces; `POST /api/ds/query` with
  `{queryType:"traceql", query:"{resource.service.name=~\"edap-.*\"}", tableType:"traces"}`
  → `200`, frames `traceID`, `startTime`, `traceService`, ….
- Dashboard `edap-tracing` (uid `edap-tracing`, 2 panels: Tempo TraceQL table
  "Recent EDAP traces", text panel with verified ids/Explore links) loads via
  `GET /api/dashboards/uid/edap-tracing` and appears in `/api/search?query=EDAP`.
- Explore: datasource **Tempo**, query type **TraceQL**,
  `{resource.service.name=~"edap-.*"}`; or the **Trace ID** lookup for a known
  id (e.g. `0e1c36755061a972c04144d9e744f8e0`).
- Existing dashboards and the Helm-managed Prometheus/Alertmanager datasource
  are unchanged (the new datasource is a separate additive ConfigMap).

### 7. Tests and builds

- `go vet ./cmd/... ./internal/...` clean; `go test ./cmd/... ./internal/... -count=1`:
  all packages pass (`internal/telemetry` 12 tests, including Kafka header
  inject/extract round-trip, traceparent replacement, no-op-when-disabled,
  consumer-parent + next-produce propagation, HTTP middleware parent/root/5xx).
- `pytest python/tests -q`: **39 passed, 44 skipped** (skips are opt-in live
  Qdrant/MCP integrations); `test_telemetry.py`: 6 passed.
- `ruff check python`: clean.
- Images rebuilt from the updated `go.mod`/`go.sum`: `edap-gateway:latest`,
  `edap-aggregator:latest`, `edap-executor:latest`.
- Normal stack after verification: gateway `/healthz` = `ok`; aggregator
  metrics `:9102` = 200; executor `/healthz` = `{"status":"ok","database":"ok"}`;
  MCP `:18065` serving (`POST /mcp` 406 on a bare GET is expected); tool-service
  `:50051`; agent API `/healthz` = `{"status":"ok",...,"model":"deepseek-chat"}`;
  Tempo `/ready` = `ready`; the `pending-cpu` fault was deleted.
- `kind`/`edap` release, alerts, Helm values, existing dashboards, existing
  datasources, README/docs outside this file, and other agents' files were not
  modified.

## Limitations and gaps

Honest list of what is verified vs. not, and why.

1. **Executor hop in the full trace came from a verification consumer group.**
   The kind `edap` release (untouched) runs its own uninstrumented executor
   which owns partitions 0–1 of the `executor` group; the Compose executor
   joined the same group and got partition 2. The action for
   `b31f35ab-…` landed on partition 1, so the kind executor persisted it
   (`pending_approval`) without emitting a span. To capture the executor hop in
   the same trace, a temporary container
   (`docker run --rm --network edap_default … -e GROUP_ID=executor-otel
   edap-executor:latest`, stopped afterwards) consumed the same `actions` topic
   under the separate group `executor-otel`; its `kafka.consume actions` span
   (parent = `kafka.produce actions`) is the executor row in trace 1. Normal
   Compose executor spans do appear in trace 4 (it owned partition 2 of
   `executor` and consumed that pre-restart action). With both the kind and
   Compose executors leaving `executor` untouched, the normal deployment's
   executor trace is only emitted for partitions the Compose executor owns, or
   for the kind executor once its image is rebuilt from this tree.
2. **Executor approve vs. execute spans.** The approve/reject HTTP handlers are
   instrumented with a server span (`POST /actions/{action_id}/approve`); the
   approval and simulated execution happen inside that span. There is no
   separate `executor.execute` child span because `internal/executor/**` was
   outside this task's write scope. With `EXECUTOR_AUTO_APPROVE=true`, ingest +
   simulated execution run inside `kafka.consume actions`; that mode is not
   what the normal stack runs (`auto_approve=false`).
3. **Python consumer group.** The default `agent` group had ~2,900 unread
   historical incidents (from earlier eval/demo runs), so replaying from its
   committed offsets would have taken hours and drowned the verification
   incident. The verification consumer ran as `AGENT_GROUP_ID=agent-otel` with
   `AGENT_AUTO_OFFSET_RESET=latest`, so it only processed newly produced
   incidents. The default `agent` group offsets/backlog were not modified.
4. **MCP / gRPC hop not linked into the same trace.** `agent.py` emits one
   `tool <name>` client span per MCP tool call (in traces 1, 3 and 4); these
   cover the MCP round trip. `toolclient.py` emits
   `grpc.toolservice.<RPC>` client spans and injects `traceparent` into gRPC
   metadata — live-verified in trace 5 against the Go tool-service — but only
   when the calling process runs with `OTEL_EXPORTER_OTLP_ENDPOINT` set (the
   already-running MCP process predates this change and was left alone; start
   MCP with `OTEL_*` exported to get its gRPC spans under service `edap-mcp`).
   In the live pipeline the MCP hop is still **not** linked: the gRPC spans
   from trace 5 come from the standalone smoke client, because
   `langchain-mcp-adapters` → FastMCP streamable-HTTP does not propagate
   `traceparent`, and `cmd/tool-service` is outside the write scope so no Go
   server span exists. Treat MCP-process gRPC spans as implemented +
   live-verified in isolation, not as part of the gateway→executor trace.
5. **Tempo image.** `grafana/tempo:latest` is Tempo **3.0.0**, whose config
   schema rejects the classic 2.x `ingester`/`compactor`/`block_retention`
   blocks. The stack pins `grafana/tempo:2.7.2` (pulled from `docker.1ms.run`
   and retagged) with the 2.x single-binary config in `deploy/tempo/tempo.yaml`.
   `storage.trace.block_retention` is also invalid in 2.7; retention is set
   under `compactor.compaction.block_retention` (24h). The Tempo image has no
   shell, so there is no Compose healthcheck; `/ready` is the readiness probe.
6. **Compose edit scope.** `deploy/compose.yml` gained the `tempo` service, the
   `tempo-data` volume, and `OTEL_EXPORTER_OTLP_ENDPOINT`/`OTEL_SERVICE_NAME`
   on `gateway`, `aggregator` and `executor` (required for them to export;
   removing those two env lines per service restores the previous no-op
   behaviour without rebuilding). All existing services and settings are
   preserved.
7. **`go build ./...` / `make test-go` (fixed during integration).** The k6 Go
   module cache had been created at `logs/k6/go/pkg/mod/...` inside the module
   tree, so `./...` picked up cached `@version` paths. It was moved to
   `logs/k6/.go` (Go ignores dot-directories) and the install docs now use that
   path; `go vet ./...`, `go test ./...` and `go build ./...` all pass cleanly
   (2026-12-19 12:55 UTC). This also covers the OTel packages.
8. **No sampling/retention tuning, no load test.** Go uses
   `ParentBased(AlwaysSample)` with a 500 ms batch (export timeout 10 s); Python
   uses `BatchSpanProcessor(schedule_delay_millis=500)`. Tempo keeps local
   blocks for 24 h. Overhead/throughput under k6 load was not measured.
9. **Grafana UI not screenshotted.** Datasource health, Tempo proxy search,
   TraceQL `ds/query`, dashboard load and `/api/search` were verified through
   the Grafana HTTP API; no browser screenshot was taken.
10. **Traces are not durable across `docker compose down -v`.** The `tempo-data`
    named volume survives `up`/`down` restarts but is removed with `-v`, like
    the other volumes.

## Files changed / added

- `deploy/tempo/tempo.yaml` (new), `deploy/compose.yml` (tempo service + volume
  + OTEL env on gateway/aggregator/executor)
- `deploy/grafana/tempo-datasource.yaml` (new),
  `deploy/grafana/edap-tracing-dashboard.yaml` (new),
  `deploy/grafana/dashboards/edap-tracing.json` (new)
- `internal/telemetry/telemetry.go`, `internal/telemetry/telemetry_test.go` (new)
- `internal/broker/kafka.go`, `cmd/gateway/main.go`, `cmd/aggregator/main.go`,
  `cmd/executor/main.go`
- `python/src/edap/telemetry.py` (new), `consumer.py`, `agent.py`, `api.py`,
  `toolclient.py`, `python/tests/test_telemetry.py` (new),
  `python/requirements.txt`, `python/pyproject.toml`
- `scripts/otel-evidence.py`, `scripts/otel-grpc-smoke.py` (new),
  `eval/results/otel-evidence.json` (new), `logs/otel/**` (captured evidence),
  `docs/otel.md` (this file)
- `go.mod`, `go.sum` (OpenTelemetry SDK/exporter modules)
