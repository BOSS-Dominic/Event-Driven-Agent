# Centralized logs — Loki + Promtail, labels, queries and trace correlation

_Status (2026-12-19): **complete and verified live** on the kind `aiops` +
Compose stack. Loki 3.5.1 and Promtail 3.5.1 run as additive Compose services;
Promtail ships the logs of every `edap-*` Docker container through the Docker
socket; Grafana has a sidecar-provisioned `loki` datasource
(`http://host.docker.internal:3100`); real gateway, aggregator and executor log
lines are searchable through both Loki and Grafana. Evidence:
[`eval/results/slo-logs-verify.json`](../eval/results/slo-logs-verify.json)
(re-run with `python scripts/logs_verify.py --out eval/results/slo-logs-verify.json`)._

This closes the P1 "centralized logs" gap. It does **not** edit any Go/Python
logging code: the services already emit structured JSON to stdout, which is
exactly what Promtail ships. Trace correlation is limited by what the logs
contain today — see [Trace correlation](#trace-correlation-honest-limits).

## At a glance

| Item | Value |
|---|---|
| Loki | `grafana/loki:3.5.1`, Compose service `loki`, container `edap-loki`, host `127.0.0.1:3100`, 168h retention, `loki-data` volume |
| Promtail | `grafana/promtail:3.5.1`, Compose service `promtail`, container `edap-promtail`, host `127.0.0.1:19080` → container `:9080`, `promtail-positions` volume |
| Config | `deploy/loki/loki-config.yaml`, `deploy/loki/promtail-config.yaml` (mounted read-only) |
| Source of logs | Docker socket (`/var/run/docker.sock:ro`), `docker_sd_configs`, name filter `edap-`, Loki/Promtail dropped |
| Label set | `job=edap-docker`, `env=local`, `container`, `service` (derived), `service_name`, `compose_project` |
| Grafana datasource | ConfigMap `edap-loki-datasource` → datasource uid `loki`, url `http://host.docker.internal:3100` (`deploy/grafana/loki-datasource.yaml`) |
| Containers shipping | 11: `edap-gateway-1`, `edap-aggregator-1`, `edap-executor-1`, `edap-lag-exporter-1`, `edap-kafka`, `edap-kafka-exporter`, `edap-redis`, `edap-postgres`, `edap-qdrant`, `edap-tempo`, `edap-vllm` |
| Verify | `python scripts/logs_verify.py` (Loki + Promtail + Grafana proxy) |
| Images | pulled 2026-12-19 through `docker.1ms.run` (Promtail also `hub.rat.dev`), retagged to `grafana/loki:3.5.1` / `grafana/promtail:3.5.1` |
| Compose change | **additive only**: `loki` + `promtail` services and `loki-data` + `promtail-positions` volumes; existing services untouched |

## Architecture

```text
Compose containers (edap-gateway-1, edap-aggregator-1, edap-executor-1, edap-kafka, ...)
        │ stdout/stderr JSON lines
        ▼
Docker daemon (unix:///var/run/docker.sock, read-only mount in edap-promtail)
        │ docker_sd_configs: containers named edap-* (edap-loki / edap-promtail dropped)
        ▼
Promtail 3.5.1 (edap-promtail)  ──push──▶  Loki 3.5.1 (edap-loki)  ──▶  loki-data volume
        :9080 inside / host :19080         host :3100 (filesystem + TSDB, 168h)
                                                     ▲
Grafana pod (kind monitoring)  ── http://host.docker.internal:3100 ──┘
        datasource uid `loki` (sidecar ConfigMap edap-loki-datasource)
```

Both are on the `edap` Compose network (`loki:3100` for Promtail). Loki is
single-binary with the filesystem object store and in-memory ring (the same
local-dev shape as Tempo), index schema v13 / TSDB, `retention_period: 168h`,
compactor retention enabled. `/ready` returns `503 Ingester not ready: waiting
for 15s after being ready` for the first ~15s after start and `200 ready`
afterwards; the images are distroless (no shell), so there is no Compose
healthcheck — verify with `/ready`, `/loki/api/v1/labels` or `docker logs`.

Promtail's own HTTP endpoint (`/ready`, `/targets`, `/metrics`) is published on
host **19080** (not 9080: on this machine two unrelated local processes already
listen on 9080, so the host side of the mapping was moved; the container still
listens on 9080). `curl http://127.0.0.1:19080/ready` → `Ready`.

## Labels

Every shipped line has these stream labels (verified with
`GET /loki/api/v1/labels` and `/loki/api/v1/label/<name>/values`):

| Label | Example | Meaning |
|---|---|---|
| `job` | `edap-docker` | constant (the Promtail scrape job) |
| `env` | `local` | constant |
| `container` | `edap-gateway-1`, `edap-aggregator-1`, `edap-vllm` | Docker container name (`__meta_docker_container_name`, leading `/` stripped) |
| `service` | `gateway`, `aggregator`, `executor`, `kafka`, `kafka-exporter`, `lag-exporter`, `vllm`, ... | **derived from the container name** (`/edap-<service>[-N]`); use this in queries |
| `service_name` | `gateway`, `vllm`, ... | Promtail's auto label from the container's Compose `service` label (same value as `service` for the current containers) |
| `compose_project` | `edap`; `task_queue_project` for `edap-vllm` | raw `com.docker.compose.project` label. `edap-vllm` is a container from another local Compose project that is named `edap-*`, so the name filter picks it up and it keeps its raw project label; queries use `service="vllm"` |
| `detected_level` | `info`, `error` | Loki structured metadata auto-detected from the JSON `level` field (not a stream label; filter explicitly with `\| json \| level="ERROR"`) |

Current values (2026-12-19 14:31 UTC):

- `service` = `aggregator, executor, gateway, kafka, kafka-exporter, lag-exporter, postgres, qdrant, redis, tempo, vllm` (11)
- `container` = `edap-aggregator-1, edap-executor-1, edap-gateway-1, edap-kafka, edap-kafka-exporter, edap-lag-exporter-1, edap-postgres, edap-qdrant, edap-redis, edap-tempo, edap-vllm` (11)
- `compose_project` = `edap`, `task_queue_project`
- `job` = `edap-docker`; `env` = `local`

The Go services log one JSON object per line with `time`, `level`, `msg`,
`service`, plus event-specific fields (`event_id`, `type`, `fingerprint`,
`incident_id`, `action_id`, `topic`, `partition`, `offset`, ...). Examples from
the live data:

```json
{"time":"2026-12-19T14:27:56.776827349Z","level":"INFO","msg":"raw event accepted","service":"gateway","event_id":"ec183ce0-...","type":"image_pull_backoff","fingerprint":"alertname=KubePodImagePullFault;..."}
{"time":"2026-12-19T14:27:56.789656459Z","level":"INFO","msg":"incident produced","service":"aggregator","incident_id":"ffdcc0a9-...","fingerprint":"alertname=KubePodImagePullFault;..."}
{"time":"2026-12-19T14:26:35.674288054Z","level":"INFO","msg":"action recorded, awaiting approval","service":"executor","action_id":"72da934c-...","incident_id":"8a6a66db-...","requires_approval":true,"topic":"actions","partition":2,"offset":18}
```

## Verified queries and evidence

Captured 2026-12-19 14:53 UTC with `python scripts/logs_verify.py` (re-run after
the paging drill; window: last 6h; full detail in
`eval/results/slo-logs-verify.json`; the first run at 14:31 had the same shape
and is superseded by this one). Direct Loki endpoint:
`http://127.0.0.1:3100/loki/api/v1/query_range`; Grafana proxy:
`/api/datasources/proxy/uid/loki/loki/api/v1/query_range`.

| # | LogQL | Result (at capture) |
|---|---|---|
| 1 | `{job="edap-docker", service="gateway"} \|= "raw event accepted"` | 5 lines / 1 stream — real gateway events, e.g. `type=image_pull_backoff` at 14:27:56, `type=pod_pending` at 14:26:26 |
| 2 | `{job="edap-docker", service="aggregator"} \|= "incident produced"` | 5 lines / 1 stream — e.g. `incident_id=ffdcc0a9-...` for `KubePodImagePullFault`, `8a6a66db-...` for `KubePodPendingFault` |
| 3 | `{job="edap-docker", service="executor"} \|~ "action\|executor started"` | 5 lines / 1 stream — e.g. `action recorded, awaiting approval` and `duplicate action delivery ignored` |
| 4 | `{job="edap-docker", service="aggregator"} \|~ "dead-lettering\|record moved to dead_letter"` | **5 lines / 2 streams** — the DLQ poison lines from the paging drill (14:45:35 UTC; see below). Before the drill this was 0 (the broad `dead_letter` query falsely matched the `aggregator started` JSON line, so the query was narrowed) |
| 5 | `{job="edap-docker", service="gateway"} \| json \| level="ERROR"` | 0 streams at capture (no gateway errors in the window) |
| 6 | `sum by (service) (count_over_time({job="edap-docker"}[5m]))` | 11 streams: `qdrant 1205, tempo 30, kafka-exporter 19, vllm 18, kafka 17, aggregator 8, redis 5, executor 4, gateway 2, postgres 1, lag-exporter 1` |
| 7 | `{job="edap-docker"} \|~ "trace_id\|traceId\|traceparent"` | **0 streams** — the logs do not carry a trace id today (see below) |

Grafana checks:

- `GET /api/datasources/uid/loki` → `uid=loki`, `type=loki`, `url=http://host.docker.internal:3100`, `access=proxy`, `readOnly=false`.
- Query through Grafana's proxy (`/api/datasources/proxy/uid/loki/loki/api/v1/query_range`, query 1) → **HTTP 200, 1 stream, 3 lines** — the Grafana pod reaches Loki on the host through `host.docker.internal:3100`.
- `GET /api/datasources` still lists the pre-existing `prometheus`, `alertmanager`, `tempo`; only `loki` was added.

### DLQ log search after the live paging drill

`scripts/paging_drill.py` produces poison records to `raw_events` and the
aggregator dead-letters them. The same event ids are searchable in Loki:

```logql
{job="edap-docker", service="aggregator"} |~ "dead-lettering|record moved to dead_letter"
{job="edap-docker", service="aggregator"} |= "platform-poison-"
```

After the 14:45 UTC drill the query returns the real poison lines (5 lines /
2 streams in the 6h window), e.g.:

```json
{"time":"2026-12-19T14:45:35.724640991Z","level":"WARN","msg":"invalid event, dead-lettering","service":"aggregator","topic":"raw_events","partition":0,"offset":9382,"error":"event missing required fields: [occurred_at]"}
{"time":"2026-12-19T14:45:35.74051577Z","level":"ERROR","msg":"record moved to dead_letter","service":"aggregator","topic":"raw_events","partition":0,"offset":9382,"attempts":0,"error":"event missing required fields: [occurred_at]"}
```

The re-run of `scripts/logs_verify.py` after the drill is the evidence of
record (`eval/results/slo-logs-verify.json` → `aggregator-deadletter`); the
matching poison event ids and dead-letter offsets are in
`eval/results/slo-paging-drill.json` (`phases.dlq`). The drill is documented in
[`runbooks/operations/paging-drill.md`](../runbooks/operations/paging-drill.md).

## Trace correlation (honest limits)

- **The logs do not contain `trace_id` / `traceId` / `traceparent`.** The probe
  `{job="edap-docker"} |~ "trace_id|traceId|traceparent"` returns 0 streams, and
  the Go services' structured log fields are `event_id`, `type`, `fingerprint`,
  `incident_id`, `action_id`, ... only. Tempo traces exist and Kafka record
  headers carry `traceparent` (see `docs/otel.md`), but the log lines are not
  annotated with the trace id. Adding it would require a Go/Python logging
  change, which is out of scope for this change (no service code was edited).
- **Consequence:** the Loki datasource deliberately has **no Tempo
  `derivedFields`** — a `trace_id` derived field would never match. The
  datasource ConfigMap is labels-only (`deploy/grafana/loki-datasource.yaml`).
- **What you can do today:**
  1. Find the failure in Loki by `service` + `| json | level="ERROR"` or by a
     message (`|= "produce raw event failed"`, `|= "dead-lettering"`).
  2. Note the timestamp and the service; open the Tempo board (`edap-tracing`)
     or Explore → Tempo and search `{resource.service.name="edap-gateway"}` etc.
     for that window. Trace ids in the verified examples are listed in
     `docs/otel.md`.
  3. Use the IDs that *are* in the logs (`event_id`, `incident_id`, `action_id`)
     to follow one event across gateway → aggregator → executor logs:
     ```logql
     {job="edap-docker", service="aggregator"} |= "<incident_id>"
     {job="edap-docker", service="executor"}  |= "<action_id>"
     ```
     `event_id` is deterministic (gateway log line) and the fingerprint is on
     the aggregator `incident produced` line; they are not the same field.
- **Follow-up to close this:** add a `trace_id` attribute to the Go/Python
  structured logs (from the OTel span context), then add a `derivedFields`
  entry to `deploy/grafana/loki-datasource.yaml`:
  `matcherRegex: '"trace_id":"(\\w+)"'`, `datasourceUid: tempo`,
  `url: '${__value.raw}'`. That is a code change outside P1-E.

## Operations

```powershell
# start/stop (additive; leaves the other services alone)
docker compose -f deploy/compose.yml up -d --no-recreate loki promtail
docker compose -f deploy/compose.yml stop loki promtail
docker compose -f deploy/compose.yml rm -sf loki promtail   # removes containers; keep volumes unless you also `docker volume rm edap_loki-data edap_promtail-positions`

# health / labels / targets
curl.exe -s http://127.0.0.1:3100/ready                     # "ready"
curl.exe -s http://127.0.0.1:3100/loki/api/v1/labels
curl.exe -s http://127.0.0.1:3100/loki/api/v1/label/service/values
curl.exe -s http://127.0.0.1:19080/ready                    # "Ready" (Promtail; /targets is an HTML page)
docker logs edap-promtail --tail 40                          # "added Docker target" lines
docker logs edap-loki --tail 40

# Grafana datasource
kubectl apply -f deploy/grafana/loki-datasource.yaml
kubectl -n monitoring get cm edap-loki-datasource
curl.exe -s -u admin:aiops http://127.0.0.1:13000/api/datasources/uid/loki

# verification (Loki + Promtail + Grafana proxy, writes evidence JSON)
python scripts/logs_verify.py --out eval/results/slo-logs-verify.json
```

In Grafana: **Explore → datasource `Loki`** → paste any LogQL from above. The
`edap-slo` board links to this document; there is no separate log dashboard
(the SLO board is metrics-only).

**Restart/recreate:** Promtail positions live in the `promtail-positions`
volume (`/positions/positions.yaml`), so a Promtail restart resumes instead of
re-shipping everything. If you change the label relabel rules, old chunks keep
their old labels — to get a clean label set, remove the two volumes and let
Promtail re-read the containers' logs (`docker compose rm -sf loki promtail;
docker volume rm edap_loki-data edap_promtail-positions; docker compose -f
deploy/compose.yml up -d loki promtail`); this is what was done when the
`service` label derivation was added.

**Retention:** 168h (`limits_config.retention_period`), enforced by the
compactor (`retention_enabled: true`, `delete_request_store: filesystem`). The
`loki-data` volume grows until the compactor deletes old chunks; check
`docker system df` / `docker volume inspect edap_loki-data` and prune with
`docker compose rm -sf loki promtail` + volume removal if disk pressure matters.

**Security (local dev):** Loki has `auth_enabled: false` and is published on
`0.0.0.0:3100`; Promtail mounts the Docker socket read-only (`:ro`) but that is
still a privileged host interface. Do not expose either on a shared network.
Promtail is deprecated upstream in favour of Grafana Alloy; `grafana/promtail`
3.5.1 is used here because it is the simplest Docker-socket shipper and matches
the task's preferred option.

## Gaps and limitations

- **Not everything is in Loki.** Promtail's Docker discovery ships the host
  Compose containers and `edap-vllm`. It does **not** ship:
  - kind pods (`edap-agent-consumer`, `edap-executor`, `edap-gateway`,
    `edap-fault-http`, `edap-lag-exporter`, `edap-mcp`, `edap-tool-service`) —
    use `kubectl -n edap logs ...`; adding `kubernetes_sd_configs` or Alloy is
    a follow-up;
  - host-run processes that are not containers: `fault-http` (`:9105`, logs in
    `logs/fault-http.log`) and the host `tool-service` (`:9104`, logs in
    `logs/tool-service.log`) — see `docker ps` / process start scripts;
  - `edap-loki` and `edap-promtail` themselves are dropped on purpose.
- **No trace_id in logs** → no Tempo derived field; correlation is by service +
  timestamp or by `event_id` / `incident_id` / `action_id` (see above).
- **No log-based alerting.** Loki's ruler is not configured; SLO/pipeline alerts
  are Prometheus rules (`alerts/*.yaml`). Logs are for diagnosis, not paging.
- **No auth/TLS, single-node, local-only.** Fine for the dev kind cluster; not
  a production logging architecture (no object storage, no HA, no multi-tenant
  limits beyond the 16 MB/s ingestion limits in the config).
- **No log dashboard** — Explore + queries in this document; adding a Loki panel
  board was not required and would duplicate Explore for the same labels.
- **`edap-vllm` labels are mixed:** it is picked up by the `edap-*` name filter
  but is a container from another local Compose project (`compose_project=
  task_queue_project`). Use `service="vllm"` / `container="edap-vllm"` rather
  than `compose_project="edap"` when you want vLLM logs.
- **Promtail's `service_name` is auto-added** and is `unknown_service` for
  containers without a Compose service label; use the derived `service` label.
- **Docker log history:** Promtail reads what the Docker daemon returns (the
  container's current log file); logs rotated away by Docker's log driver are
  not available. A container recreate starts a new stream.
- **Loki startup:** `/ready` is 503 for the first ~15s after start; Promtail
  retries pushes, so no lines are lost (verified: after a clean volume reset,
  history was re-shipped and queries returned data).
- **Port 9080 conflict:** host 9080 was already bound by unrelated local
  processes; Promtail's host endpoint is 19080. `curl :9080` returning
  `301 about:blank` is that other process, not Promtail.

## Files in this change set

| Path | Status | Purpose |
|---|---|---|
| `deploy/compose.yml` | modified (additive) | `loki` + `promtail` services, `loki-data` + `promtail-positions` volumes; existing services untouched |
| `deploy/loki/loki-config.yaml` | new | Loki single-binary config (3100, filesystem + TSDB v13, 168h retention) |
| `deploy/loki/promtail-config.yaml` | new | Docker-socket discovery, `edap-*` filter, label relabeling |
| `deploy/grafana/loki-datasource.yaml` | new | Grafana datasource ConfigMap (uid `loki`, `http://host.docker.internal:3100`) |
| `scripts/logs_verify.py` | new | Loki + Promtail + Grafana proxy verification (JSON evidence) |
| `docs/logs.md` | new | This document |
| `eval/results/slo-logs-verify.json` | new | Verification evidence (labels, container/service lists, query results, Grafana proxy) |
| `logs/slo/` | new (gitignored) | Optional local artifacts; the evidence file above is the record of truth |

Out of scope and untouched: Go/Python logging code, `deploy/helm/edap` chart,
`alerts/*`, `docs/grafana.md`, existing dashboards/ConfigMaps, `README.md`.
The workstream made no commits; root committed the SLO/Loki/paging work and
evidence in `086cb41` (plus the 2026-12-20 docs updates).

## Cleanup / revert

```powershell
docker compose -f deploy/compose.yml rm -sf loki promtail
docker volume rm edap_loki-data edap_promtail-positions
kubectl delete -f deploy/grafana/loki-datasource.yaml
# optional: remove the Compose blocks added for loki/promtail (the only changes
# to deploy/compose.yml are the two services and two volumes)
```

Deleting the datasource ConfigMap makes the sidecar remove the `loki` datasource
on its next sync; no Grafana restart is needed (same mechanism as
`tempo-datasource.yaml`).
