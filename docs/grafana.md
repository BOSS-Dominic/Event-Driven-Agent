# Grafana Dashboards — EDAP metric boards + Tempo tracing

_Last verified: 2026-12-19 12:56 UTC against the kind `aiops` cluster
(kube-prometheus-stack in namespace `monitoring`, Grafana `13.3.0`); the
2026-12-18 sections below remain as the historical acceptance record unless
superseded by the 2026-12-19 update._

Five metric dashboards are provisioned as code from `deploy/grafana/dashboards/*.json`
through ConfigMaps watched by the Grafana sidecar, plus the Tier 2 **Tracing**
board and Tempo datasource (`deploy/grafana/tempo-datasource.yaml`,
[otel.md](otel.md)). All five metric boards load in the live Grafana and show
**real Prometheus data** from the host-run EDAP services, vLLM and
kafka-exporter: the four core boards plus the Tier 3 Kafka Runtime board.

> **Tier 2 tracing addendum:** the sixth board `EDAP - Tracing` (uid
> `edap-tracing`) queries Tempo via the sidecar-provisioned `tempo` datasource
> (`http://host.docker.internal:3200`); it lists recent EDAP traces and the
> verified 17-span trace ids. Full evidence and query examples:
> [otel.md](otel.md). It is intentionally not counted in the five screenshot
> captures below.
>
> The vLLM board is now live (the earlier "pending wiring" state is historical);
> no mock or synthetic metrics were added to any board.

> **2026-12-19 update (supersedes "pending" notes below):** vLLM v0.31 is live on
> `:18080` and scraped; the vLLM board shows real TTFT/queueing/KV-cache data
> (`vllm:kv_cache_usage_perc`, not the older `gpu_cache_usage_perc`). The Tool
> service scrape (`:9104`) and Tier 3 Kafka Runtime board
> (`edap-kafka-runtime`, kafka-exporter on `:9308`) are live too. The old
> "broker/JMX pending T3" and "tool-service pending scrape" notes are retained
> only as history. See [vllm-ttft.md](vllm-ttft.md) and [tier3.md](tier3.md).

## At a glance

| # | Board | UID | Source JSON | ConfigMap | Screenshot | Live data today |
|---|---|---|---|---|---|---|
| 1 | EDAP - Event Pipeline (overview) | `edap-pipeline` | `deploy/grafana/dashboards/edap-pipeline.json` | `deploy/grafana/edap-pipeline-dashboard.yaml` | [`docs/images/grafana-edap-pipeline.png`](images/grafana-edap-pipeline.png) | **Yes** — live gateway/aggregator/incident/lag data |
| 2 | EDAP - Kafka & Consumer Lag | `edap-kafka-consumer` | `deploy/grafana/dashboards/edap-kafka-consumer.json` | `deploy/grafana/edap-kafka-consumer-dashboard.yaml` | [`docs/images/grafana-edap-kafka-consumer.png`](images/grafana-edap-kafka-consumer.png) | **Yes** — lag, rates, outcomes, retries/DLQ; broker/JMX pending T3 |
| 3 | EDAP - HTTP 5xx & API Health | `edap-http-health` | `deploy/grafana/dashboards/edap-http-health.json` | `deploy/grafana/edap-http-health-dashboard.yaml` | [`docs/images/grafana-edap-http-health.png`](images/grafana-edap-http-health.png) | **Yes** — real 5xx load captured; tool-service pending scrape |
| 4 | EDAP - vLLM Serving | `edap-vllm-serving` | `deploy/grafana/dashboards/edap-vllm-serving.json` | `deploy/grafana/edap-vllm-serving-dashboard.yaml` | [`docs/images/grafana-edap-vllm-serving.png`](images/grafana-edap-vllm-serving.png) | **Yes** — live since 2026-12-19: TTFT P50/P95/P99, queueing, KV cache, tokens from real vLLM at `:18080` |
| 5 | EDAP - Kafka Runtime (Tier 3) | `edap-kafka-runtime` | `deploy/grafana/dashboards/edap-kafka-runtime.json` | `deploy/grafana/edap-kafka-runtime-dashboard.yaml` | [`docs/images/grafana-edap-kafka-runtime.png`](images/grafana-edap-kafka-runtime.png) | **Yes** — kafka-exporter broker/topic/partition metrics and KEDA `aggregator-k8s` consumer-group lag |
| 6 | EDAP - Tracing (Tier 2, Tempo) | `edap-tracing` | `deploy/grafana/dashboards/edap-tracing.json` | `deploy/grafana/edap-tracing-dashboard.yaml` | API-verified (no PNG; [otel.md](otel.md)) | **Yes** — Tempo TraceQL table + verified trace ids across gateway/aggregator/consumer/executor |

The existing preview board was **extended in place** rather than replaced:
`edap-pipeline` keeps its UID, file name and title, and its ConfigMap and
screenshot were overwritten with the full overview board. The README links to
`deploy/grafana/dashboards/edap-pipeline.json` and
`docs/images/grafana-edap-pipeline.png` therefore remain valid (README itself
was not edited).

Panel counts include rows and text panels:
`edap-pipeline` 25 = 20 data + 5 rows;
`edap-kafka-consumer` 18 = 12 data + 5 rows + 1 text;
`edap-http-health` 24 = 16 data + 7 rows + 1 text;
`edap-vllm-serving` 20 = 13 data + 5 rows + 2 text.

## Screenshots

Captured from the live Grafana at 1600 px width during the real retry-storm load
described under [Live evidence](#live-evidence); time range `now-30m` unless
noted. See [Regenerating screenshots](#regenerating-screenshots).

![EDAP - Event Pipeline](images/grafana-edap-pipeline.png)

_EDAP - Event Pipeline (`edap-pipeline`): live totals and health stats, 5m
gateway/aggregator throughput, outcomes vs incidents, per-partition lag and P95
processing latency. Captured ~25 s into the load; the http_5xx alert event has
already flowed through the gateway into the aggregator._

![EDAP - Kafka & Consumer Lag](images/grafana-edap-kafka-consumer.png)

_EDAP - Kafka & Consumer Lag (`edap-kafka-consumer`): real consumer-lag series
and spike (partition 1 peaked at 101 around 14:35–14:36 UTC), gateway and
aggregator rates, retries/DLQ and the clearly labelled pending-T3 section._

![EDAP - HTTP 5xx & API Health](images/grafana-edap-http-health.png)

_EDAP - HTTP 5xx & API Health (`edap-http-health`): 100% `/api` 5xx ratio,
9.78 req/s, 4.00 backend calls per `/api` request, 3K 5xx responses in 5m,
upstream retries and real latency, with the 20% alert threshold drawn on the
ratio panel. Captured mid-load._

![EDAP - vLLM Serving](images/grafana-edap-vllm-serving.png)

_EDAP - vLLM Serving (`edap-vllm-serving`), recaptured 2026-12-19 11:08 UTC:
real TTFT P50/P95/P99 and the TTFT-01/TTFT-02 load spikes, requests running vs
waiting, KV-cache usage peaks ~90%, and real token counters. `vLLM metric
series in Prometheus` shows 360 series. (The historical 2026-12-18 "pending"
capture is superseded by this live one.)_

## Board 5 — EDAP - Kafka Runtime (Tier 3)

- **UID:** `edap-kafka-runtime`; tags `edap`, `kafka`, `tier3`.
- **Source:** `deploy/grafana/dashboards/edap-kafka-runtime.json` → ConfigMap
  `edap-kafka-runtime-dashboard`.
- **Data:** kafka-exporter (`danielqsj/kafka-exporter:v1.9.0`, Compose service,
  host `:9308`, scraped by the `kafka-exporter` job in Prometheus). Panels cover
  brokers, topics, partitions, under-replicated/offline partitions, consumer
  groups, per-partition lag and KEDA's `aggregator-k8s` lag/members.
- **Live evidence and screenshot:** [tier3.md](tier3.md) and
  `docs/images/grafana-edap-kafka-runtime.png`.

## Common data sources, selectors and conventions

- **Datasource:** Prometheus, UID `prometheus` (in-cluster
  `http://monitoring-kube-prometheus-prometheus.monitoring:9090/`). Every panel
  pins `{"type": "prometheus", "uid": "prometheus"}`.
- **Scrape job:** `edap-go-services` (15 s interval) from the
  `additionalScrapeConfigs` in `deploy/helm/kube-prometheus-stack-values.yaml`.
  Targets and owning series:

  | Target / `instance` | Service | Board metrics |
  |---|---|---|
  | `host.docker.internal:9101` | gateway (`cmd/gateway`) | `edap_gateway_webhook_requests_total{result}`, `edap_gateway_events_produced_total{type}`, `edap_gateway_alerts_ignored_total` |
  | `host.docker.internal:9102` | aggregator (`cmd/aggregator`) | `edap_aggregator_events_processed_total{outcome}`, `edap_aggregator_incidents_produced_total`, `edap_aggregator_retries_total`, `edap_aggregator_dead_letters_total`, `edap_aggregator_process_duration_seconds_bucket{outcome,le}` |
  | `host.docker.internal:9103` | lag exporter | `edap_consumer_lag{group,topic,partition}`, `edap_aggregator_lag_poll_errors_total` |
  | `host.docker.internal:9105` | fault-http (`cmd/fault-http`) | `edap_http_requests_total{route,code}`, `edap_http_upstream_retries_total{route}`, `edap_http_request_duration_seconds_bucket{route,le}` |

  `host.docker.internal:9104` (tool-service) is **not** in the scrape job — see
  [Gaps](#gaps-and-known-limitations).
- **Instance filtering:** several Go services register the same shared counter
  families and export zero-valued copies (for example `:9101` exports
  `edap_aggregator_retries_total 0`). Every query therefore filters by the
  owning `instance` label. `edap_consumer_lag` and `edap_http_*` only exist on
  their owning target.
- **Two equivalent label sets:** `job="edap-go-services"` is used for `up`
  health stats; data queries use the `instance="host.docker.internal:910x"`
  label (matching the existing preview board).
- **`or vector(0)`:** appended only after label-less aggregations (`sum(...)`,
  `max(...)`, `count(...)`) so a stat shows `0` rather than `No data` when a
  counter has no series yet. It is not appended to labelled selectors (`or`
  would return both the labelled series and the empty-vector `0`).
- **Histogram quantiles:** HTTP and aggregator quantile queries are wrapped
  `(histogram_quantile(...) >= 0)` so an idle 5m window yields "No data"/0
  instead of `NaN`; vLLM queries are kept in plain standard form.
- **Time range / refresh:** default `now-30m` to `now`, auto-refresh `10s`,
  timezone `browser`. Rows are expanded; cross-board links sit in the top
  navigation bar of each board.
- **Units:** `percentunit` for ratios/cache usage, `reqps` for request rates,
  `s` for latency, `short` for counts and per-second event/incident rates.
- **Counter resets:** a service restart resets its counters (the aggregator's
  counters had reset before the capture — e.g. incidents went from 26 at 13:59
  to 4 at 14:38 while the gateway kept accepting webhooks — so the totals row is
  explicitly "since process start"). `increase()`/`rate()` handle resets.
- **Alerts mirror:** the HTTP board's `/api` 5xx ratio expression is the same
  formula as `KubeHTTP5xxFault` in `alerts/k8s-fault-rules.yaml` (1m windows,
  `clamp_min(..., 0.001)`, 20% threshold, >0.1 5xx req/s), so the panel and the
  alert agree.

## Board 1 — EDAP - Event Pipeline (overview)

- **UID:** `edap-pipeline` (same as the original preview board)
- **File / ConfigMap:** `deploy/grafana/dashboards/edap-pipeline.json` →
  ConfigMap `edap-pipeline-dashboard` in `monitoring`
- **Grafana URL:** `http://127.0.0.1:13000/d/edap-pipeline/`
- **Tags:** `edap`, `kafka`, `pipeline`, `grafana`
- **Purpose:** one-screen overview of the EDAP event path: gateway webhook
  requests and events by fault type, aggregator outcomes (processed /
  suppressed / duplicate), incidents, retries, dead letters, consumer lag and
  processing latency, with a live totals row.

### Row: Live totals (since service start) — 6 stats, instant last sample

| Panel | Type | PromQL |
|---|---|---|
| Webhook accepted | stat | `sum(edap_gateway_webhook_requests_total{instance="host.docker.internal:9101",result="accepted"}) or vector(0)` |
| Events produced | stat | `sum(edap_gateway_events_produced_total{instance="host.docker.internal:9101"}) or vector(0)` |
| Incidents produced | stat | `sum(edap_aggregator_incidents_produced_total{instance="host.docker.internal:9102"}) or vector(0)` |
| Processed | stat | `sum(edap_aggregator_events_processed_total{instance="host.docker.internal:9102",outcome="processed"}) or vector(0)` |
| Suppressed | stat | `sum(edap_aggregator_events_processed_total{instance="host.docker.internal:9102",outcome="suppressed"}) or vector(0)` |
| Consumer lag | stat | `sum(edap_consumer_lag{group="aggregator",topic="raw_events"}) or vector(0)` |

`Consumer lag` uses thresholds green → orange at 1 → red at 100, matching the
`> 100` condition of `KubeKafkaConsumerLagFault`.

### Row: Pipeline health (totals) — 6 stats

| Panel | Type | PromQL |
|---|---|---|
| Retries | stat | `sum(edap_aggregator_retries_total{instance="host.docker.internal:9102"}) or vector(0)` |
| Dead letters | stat | `sum(edap_aggregator_dead_letters_total{instance="host.docker.internal:9102"}) or vector(0)` |
| Duplicates | stat | `sum(edap_aggregator_events_processed_total{instance="host.docker.internal:9102",outcome="duplicate"}) or vector(0)` |
| Alerts ignored | stat | `sum(edap_gateway_alerts_ignored_total{instance="host.docker.internal:9101"}) or vector(0)` |
| Events / 5m | stat | `sum(increase(edap_gateway_events_produced_total{instance="host.docker.internal:9101"}[5m])) or vector(0)` |
| Incidents / 5m | stat | `sum(increase(edap_aggregator_incidents_produced_total{instance="host.docker.internal:9102"}[5m])) or vector(0)` |

Retries/dead-letters highlight orange/red on any increase; alerts ignored are
resolved or malformed webhooks that the gateway does not turn into events.

### Row: Throughput & outcomes — 4 timeseries

| Panel | PromQL (legend) |
|---|---|
| Gateway webhook requests / 5m | `sum by (result) (increase(edap_gateway_webhook_requests_total{instance="host.docker.internal:9101"}[5m]))` (`webhook {{result}}`)<br>`sum(increase(edap_gateway_alerts_ignored_total{instance="host.docker.internal:9101"}[5m]))` (`alerts ignored`) |
| Gateway events produced / 5m by type | `sum by (type) (increase(edap_gateway_events_produced_total{instance="host.docker.internal:9101"}[5m]))` (`{{type}}`) |
| Aggregator outcomes / 5m | `sum by (outcome) (increase(edap_aggregator_events_processed_total{instance="host.docker.internal:9102"}[5m]))` (`{{outcome}}`) |
| Incidents produced / 5m | `sum(increase(edap_aggregator_incidents_produced_total{instance="host.docker.internal:9102"}[5m]))` (`incidents / 5m`)<br>`sum(increase(edap_aggregator_events_processed_total{instance="host.docker.internal:9102"}[5m]))` (`events processed / 5m`) |

### Row: Consumer lag & processing latency — 2 timeseries

| Panel | PromQL (legend) |
|---|---|
| Consumer lag by partition | `edap_consumer_lag{group="aggregator",topic="raw_events"}` (`partition {{partition}}`) |
| Aggregator processing latency P95 by outcome | `(histogram_quantile(0.95, sum by (le, outcome) (rate(edap_aggregator_process_duration_seconds_bucket{instance="host.docker.internal:9102"}[5m]))) >= 0)` (`P95 {{outcome}}`) |

### Row: Retries, dead letters & lag exporter — 2 timeseries

| Panel | PromQL (legend) |
|---|---|
| Aggregator retries & dead letters / 5m | `sum(increase(edap_aggregator_retries_total{instance="host.docker.internal:9102"}[5m]))` (`retries`)<br>`sum(increase(edap_aggregator_dead_letters_total{instance="host.docker.internal:9102"}[5m]))` (`dead letters`) |
| Lag exporter poll errors / 5m | `sum(increase(edap_aggregator_lag_poll_errors_total{instance="host.docker.internal:9103"}[5m]))` (`lag poll errors`) |

## Board 2 — EDAP - Kafka & Consumer Lag

- **UID:** `edap-kafka-consumer`
- **File / ConfigMap:** `deploy/grafana/dashboards/edap-kafka-consumer.json` →
  ConfigMap `edap-kafka-consumer-dashboard`
- **Grafana URL:** `http://127.0.0.1:13000/d/edap-kafka-consumer/`
- **Tags:** `edap`, `kafka`, `consumer-lag`, `t3-pending`
- **Purpose:** Kafka-facing view: `edap_consumer_lag{group,topic,partition}` from
  the lag exporter, gateway/aggregator rates, outcomes over time, incidents,
  retries, DLQ and lag-poll errors. The broker/JMX runtime section is a labelled
  text panel because those metrics are not scraped yet (T3) — no broker panels
  were invented.

### Row: Consumer lag — 4 stats

| Panel | Type | PromQL |
|---|---|---|
| Total consumer lag (raw_events) | stat | `sum(edap_consumer_lag{group="aggregator",topic="raw_events"}) or vector(0)` |
| Max partition lag | stat | `max(edap_consumer_lag{group="aggregator",topic="raw_events"}) or vector(0)` |
| Lag exporter target | stat (UP/DOWN) | `sum(up{job="edap-go-services",instance="host.docker.internal:9103"}) or vector(0)` |
| Lag poll errors (total) | stat | `sum(edap_aggregator_lag_poll_errors_total{instance="host.docker.internal:9103"}) or vector(0)` |

Total/max lag highlight orange at 1 and red at 100 (`KubeKafkaConsumerLagFault`
fires above 100 for 30 s). `Lag exporter target` maps `1 → UP` (green),
`0 → DOWN` (red).

### Row: Lag detail — 2 timeseries

| Panel | PromQL (legend) |
|---|---|
| Consumer lag by group / topic / partition | `edap_consumer_lag` (`{{group}} / {{topic}} / p{{partition}}`) |
| Consumer lag: total vs max partition | `sum(edap_consumer_lag{group="aggregator",topic="raw_events"})` (`total`)<br>`max(edap_consumer_lag{group="aggregator",topic="raw_events"})` (`max partition`) |

### Row: Gateway & aggregator rates — 4 timeseries

| Panel | PromQL (legend) |
|---|---|
| Gateway events produced rate by type (events/s) | `sum by (type) (rate(edap_gateway_events_produced_total{instance="host.docker.internal:9101"}[2m]))` (`{{type}}`) |
| Gateway webhook requests / 5m | `sum by (result) (increase(edap_gateway_webhook_requests_total{instance="host.docker.internal:9101"}[5m]))` (`webhook {{result}}`)<br>`sum(increase(edap_gateway_alerts_ignored_total{instance="host.docker.internal:9101"}[5m]))` (`alerts ignored`) |
| Aggregator outcomes over time (events/s) | `sum by (outcome) (rate(edap_aggregator_events_processed_total{instance="host.docker.internal:9102"}[2m]))` (`{{outcome}}`) |
| Incidents produced rate (incidents/s) | `sum(rate(edap_aggregator_incidents_produced_total{instance="host.docker.internal:9102"}[2m]))` (`incidents/s`)<br>`sum(rate(edap_aggregator_events_processed_total{instance="host.docker.internal:9102"}[2m]))` (`events processed/s`) |

### Row: Retries, DLQ & lag poll errors — 2 timeseries

| Panel | PromQL (legend) |
|---|---|
| Aggregator retries & dead letters / 5m | `sum(increase(edap_aggregator_retries_total{instance="host.docker.internal:9102"}[5m]))` (`retries`)<br>`sum(increase(edap_aggregator_dead_letters_total{instance="host.docker.internal:9102"}[5m]))` (`dead letters`) |
| Lag exporter poll errors / 5m | `sum(increase(edap_aggregator_lag_poll_errors_total{instance="host.docker.internal:9103"}[5m]))` (`lag poll errors`) |

### Row: Kafka broker / JMX runtime — PENDING T3 (text panel)

Text panel "Kafka broker runtime is pending T3": explains that
`kafka_server_*`, `kafka_controller_*`, `kafka_log_*`, `kafka_network_*` and
consumer-group coordinator metrics are not scraped, what is available today
(`edap_consumer_lag` + application counters), and that broker panels will be
added in T3 once an exporter/target exists. No broker queries are present.

## Board 3 — EDAP - HTTP 5xx & API Health

- **UID:** `edap-http-health`
- **File / ConfigMap:** `deploy/grafana/dashboards/edap-http-health.json` →
  ConfigMap `edap-http-health-dashboard`
- **Grafana URL:** `http://127.0.0.1:13000/d/edap-http-health/`
- **Tags:** `edap`, `http`, `5xx`, `fault-http`
- **Purpose:** fault-http (`:9105`) 5xx and API health: request rate by route and
  status, `/api` 5xx ratio (alert-compatible), backend attempts/amplification,
  upstream retries, request duration, status breakdown. The `tool-service`
  (`:9104`) metrics are not scraped and therefore not plotted; the board has a
  clearly labelled pending-scrape section instead.

> **Reading the two 5xx stats:** `5xx ratio (/api, 1m)` is the alert's
> `/api`-only ratio (100% during retry_storm). `5xx responses / 5m (all routes)`
> counts `/api` **and** `/backend` 5xx responses, so in `retry_storm` it is
> roughly 5× the number of `/api` requests (1 gateway 500 + 4 backend 500s per
> request). The 5xx ratio panel and the `KubeHTTP5xxFault` rule use the same
> `/api`-only expression.

### Row: Live totals (fault-http :9105) — 4 stats

| Panel | Type | PromQL |
|---|---|---|
| 5xx ratio (/api, 1m) | stat, percentunit | `sum(rate(edap_http_requests_total{instance="host.docker.internal:9105",route="/api",code=~"5.."}[1m])) / clamp_min(sum(rate(edap_http_requests_total{instance="host.docker.internal:9105",route="/api"}[1m])), 0.001) or vector(0)` |
| 5xx responses / 5m (all routes) | stat | `sum(increase(edap_http_requests_total{instance="host.docker.internal:9105",code=~"5.."}[5m])) or vector(0)` |
| API request rate (/api, 1m) | stat, reqps | `sum(rate(edap_http_requests_total{instance="host.docker.internal:9105",route="/api"}[1m])) or vector(0)` |
| fault-http scrape target | stat (UP/DOWN) | `sum(up{job="edap-go-services",instance="host.docker.internal:9105"}) or vector(0)` |

### Row: Backend amplification, retries & latency — 4 stats

| Panel | Type | PromQL |
|---|---|---|
| Backend attempts / 1m | stat | `sum(increase(edap_http_requests_total{instance="host.docker.internal:9105",route="/backend"}[1m])) or vector(0)` |
| Backend calls per /api request | stat | `sum(rate(edap_http_requests_total{instance="host.docker.internal:9105",route="/backend"}[1m])) / clamp_min(sum(rate(edap_http_requests_total{instance="host.docker.internal:9105",route="/api"}[1m])), 0.001) or vector(0)` |
| Upstream retries / 1m | stat | `sum(increase(edap_http_upstream_retries_total{instance="host.docker.internal:9105"}[1m])) or vector(0)` |
| Request duration P95 (/api, 5m) | stat, s | `(histogram_quantile(0.95, sum by (le) (rate(edap_http_request_duration_seconds_bucket{instance="host.docker.internal:9105",route="/api"}[5m]))) >= 0) or vector(0)` |

`Backend calls per /api request` is the amplification signal: ~1 in `ok` /
`timeout`, **4.00** in `retry_storm` (initial attempt + 3 retries).

### Row: 5xx ratio & request mix — 2 timeseries

| Panel | PromQL (legend) |
|---|---|
| HTTP request rate by route & code (1m) | `sum by (route, code) (rate(edap_http_requests_total{instance="host.docker.internal:9105"}[1m]))` (`{{route}} {{code}}`) |
| 5xx ratio (/api) vs 20% alert threshold | `sum(rate(edap_http_requests_total{instance="host.docker.internal:9105",route="/api",code=~"5.."}[1m])) / clamp_min(sum(rate(edap_http_requests_total{instance="host.docker.internal:9105",route="/api"}[1m])), 0.001) or vector(0)` (`5xx ratio (/api)`) |

The ratio panel is pinned to 0–1 (`percentunit`) and draws dashed threshold
lines at 20% (orange, the alert's firing threshold) and 50% (red).

### Row: Backend amplification & retries — 2 timeseries

| Panel | PromQL (legend) |
|---|---|
| Backend attempts vs /api requests (1m rate) | `sum(rate(edap_http_requests_total{instance="host.docker.internal:9105",route="/backend"}[1m]))` (`backend attempts/s`)<br>`sum(rate(edap_http_requests_total{instance="host.docker.internal:9105",route="/api"}[1m]))` (`/api requests/s`) |
| Upstream retries vs /api requests (1m rate) | `sum(rate(edap_http_upstream_retries_total{instance="host.docker.internal:9105"}[1m]))` (`upstream retries/s`)<br>`sum(rate(edap_http_requests_total{instance="host.docker.internal:9105",route="/api"}[1m]))` (`/api requests/s`) |

### Row: Request duration — 2 timeseries

| Panel | PromQL (legend) |
|---|---|
| Request duration P50 / P95 / P99 (/api, 5m) | `(histogram_quantile(0.50, sum by (le) (rate(edap_http_request_duration_seconds_bucket{instance="host.docker.internal:9105",route="/api"}[5m]))) >= 0)` (`P50`)<br>`(histogram_quantile(0.95, sum by (le) (rate(edap_http_request_duration_seconds_bucket{instance="host.docker.internal:9105",route="/api"}[5m]))) >= 0)` (`P95`)<br>`(histogram_quantile(0.99, sum by (le) (rate(edap_http_request_duration_seconds_bucket{instance="host.docker.internal:9105",route="/api"}[5m]))) >= 0)` (`P99`) |
| Request duration P95 by route (5m) | `(histogram_quantile(0.95, sum by (le, route) (rate(edap_http_request_duration_seconds_bucket{instance="host.docker.internal:9105"}[5m]))) >= 0)` (`{{route}} P95`) |

### Row: Status code breakdown — 2 timeseries

| Panel | PromQL (legend) |
|---|---|
| 5xx responses / 1m by route & code | `sum by (route, code) (increase(edap_http_requests_total{instance="host.docker.internal:9105",code=~"5.."}[1m]))` (`{{route}} {{code}}`) |
| All responses / 1m by route & code | `sum by (route, code) (increase(edap_http_requests_total{instance="host.docker.internal:9105"}[1m]))` (`{{route}} {{code}}`) |

### Row: tool-service metrics — PENDING SCRAPE (text panel)

Text panel "tool-service (:9104) is not scraped yet": documents that
`edap_tool_requests_total{method,code}` and
`edap_tool_duration_seconds_{bucket,sum,count}` exist on `:9104` but the
`edap-go-services` job only targets `:9101`, `:9102`, `:9103`, `:9105`; no
tool-service panels or mock data are present. See [Gaps](#gaps-and-known-limitations).

## Board 4 — EDAP - vLLM Serving (live since 2026-12-19)

- **UID:** `edap-vllm-serving`
- **File / ConfigMap:** `deploy/grafana/dashboards/edap-vllm-serving.json` →
  ConfigMap `edap-vllm-serving-dashboard`
- **Grafana URL:** `http://127.0.0.1:13000/d/edap-vllm-serving/`
- **Tags:** `edap`, `vllm`
- **Purpose:** vLLM serving view using the observed vLLM v0.31 metrics: TTFT
  P50/P95/P99, requests running/waiting, KV-cache usage, prompt/generation
  tokens and throughput. It is live: `host.docker.internal:18080` is scraped by
  the `edap-go-services` job and `vllm:*` series are present. The top text
  panel documents the runtime, metric-name gotchas, and the measured TTFT
  probes; no mock, seeded or synthetic series were added.

The historical 2026-12-18 state ("No data", pending wiring) was superseded on
2026-12-19 when vLLM v0.31.0 started on port 18080; wiring/runtime notes are in
[vllm-ttft.md](vllm-ttft.md). vLLM v0.31 exposes `vllm:kv_cache_usage_perc`
(not `gpu_cache_usage_perc`), and `--disable-log-stats` must be off.

### Row: Live serving (populates once scraped) — 6 stats

| Panel | Type | PromQL |
|---|---|---|
| TTFT P95 (5m) | stat, s | `histogram_quantile(0.95, sum by (le) (rate(vllm:time_to_first_token_seconds_bucket[5m])))` |
| TTFT P50 (5m) | stat, s | `histogram_quantile(0.50, sum by (le) (rate(vllm:time_to_first_token_seconds_bucket[5m])))` |
| TTFT P99 (5m) | stat, s | `histogram_quantile(0.99, sum by (le) (rate(vllm:time_to_first_token_seconds_bucket[5m])))` |
| Requests running | stat | `sum(vllm:num_requests_running)` |
| Requests waiting | stat | `sum(vllm:num_requests_waiting)` |
| GPU KV cache usage | stat, percentunit | `max(vllm:gpu_cache_usage_perc)` |

### Row: Time to first token — 2 timeseries

| Panel | PromQL (legend) |
|---|---|
| TTFT quantiles P50 / P95 / P99 (5m) | `histogram_quantile(0.50, sum by (le) (rate(vllm:time_to_first_token_seconds_bucket[5m])))` (`P50`)<br>`histogram_quantile(0.95, sum by (le) (rate(vllm:time_to_first_token_seconds_bucket[5m])))` (`P95`)<br>`histogram_quantile(0.99, sum by (le) (rate(vllm:time_to_first_token_seconds_bucket[5m])))` (`P99`) |
| TTFT P95 by model (5m) | `histogram_quantile(0.95, sum by (le, model_name) (rate(vllm:time_to_first_token_seconds_bucket[5m])))` (`{{model_name}}`) |

### Row: Concurrency & KV cache — 2 timeseries

| Panel | PromQL (legend) |
|---|---|
| Requests running vs waiting | `sum(vllm:num_requests_running)` (`running`)<br>`sum(vllm:num_requests_waiting)` (`waiting`) |
| GPU KV cache usage (0-1) | `max(vllm:gpu_cache_usage_perc)` (`max`) |

### Row: Tokens — 2 timeseries

| Panel | PromQL (legend) |
|---|---|
| Token throughput (tokens/s, 5m rate) | `sum(rate(vllm:generation_tokens_total[5m]))` (`generation tokens/s`)<br>`sum(rate(vllm:prompt_tokens_total[5m]))` (`prompt tokens/s`) |
| Token counters (cumulative) | `sum(vllm:generation_tokens_total)` (`generation tokens`)<br>`sum(vllm:prompt_tokens_total)` (`prompt tokens`) |

### Row: Wiring status — 1 stat + 1 text panel

| Panel | Type | PromQL / content |
|---|---|---|
| vLLM metric series in Prometheus | stat (orange at 0, green at ≥1) | `count({__name__=~"vllm:.*"}) or vector(0)` — currently `0` |
| How to wire vLLM metrics | text | Steps: run vLLM with `/metrics`; add the target (e.g. `host.docker.internal:8000`) to `additionalScrapeConfigs` or a dedicated `vllm` job and upgrade the release; confirm `count({__name__=~"vllm:.*"}) > 0`; add the `VLLMTTFTDegradation` alert rule and run `ttft-01`/`ttft-02`. |

> **Metric-name caveat:** the queries follow the names in
> `runbooks/vllm/ttft-degradation.md` and this task's specification. vLLM has
> changed/renamed some `/metrics` families across releases; if the deployed
> version exposes different names (for example a renamed KV-cache gauge),
> update the affected expressions before wiring. Do not replace them with mock
> data.

## Provisioning and apply

The JSON boards in `deploy/grafana/dashboards/` are the **source of truth**.
`deploy/grafana/build_dashboards.py` (stdlib only) generates one ConfigMap per
board. Do not hand-edit the generated YAML.

```text
dashboards/<uid>.json  ->  <uid>-dashboard.yaml   (ConfigMap <uid>-dashboard, namespace monitoring)
```

Each ConfigMap has `metadata.labels.grafana_dashboard: "1"` and a
`data.<uid>.json` key containing the board JSON. `build_dashboards.py` enforces
`uid == file stem`, unique UIDs and non-empty panels.

How the sidecar picks them up (kube-prometheus-stack defaults in this cluster):

1. The `grafana-sc-dashboard` sidecar watches ConfigMaps in all namespaces
   labelled `grafana_dashboard=1` (and writes them to `/tmp/dashboards`).
2. Grafana's file provider (`/etc/grafana/provisioning/dashboards/sc-dashboardproviders.yaml`)
   loads `/tmp/dashboards` into folder `''` (General), with
   `allowUiUpdates: false` and `updateIntervalSeconds: 30`.
3. The sidecar runs `sidecar-reload.py` after each sync, which POSTs to
   `http://localhost:3000/api/admin/provisioning/dashboards/reload`; the
   provisioning reload is what makes a changed JSON live immediately. No
   Grafana restart is normally required.

Generate/check and apply (from the repo root):

```bash
# 1. Regenerate ConfigMaps from the dashboard JSON (and verify they are in sync)
python deploy/grafana/build_dashboards.py
python deploy/grafana/build_dashboards.py --check

# 2. Apply all four ConfigMaps to the monitoring namespace
kubectl apply -f deploy/grafana/

# 3. Confirm the ConfigMaps exist
kubectl -n monitoring get cm -l grafana_dashboard=1
```

From PowerShell the same commands work; the apply step reports one `configured`
(for the extended `edap-pipeline-dashboard`) and three `created` on first apply.

Verify the sidecar and Grafana picked the boards up (wait ~10–30 s):

```bash
# Files written into the Grafana pod by the sidecar
kubectl -n monitoring exec deploy/monitoring-grafana -c grafana-sc-dashboard -- ls -l /tmp/dashboards

# Sidecar sync + provisioning reload log lines
kubectl -n monitoring logs deploy/monitoring-grafana -c grafana-sc-dashboard --tail=20

# Grafana API (local-dev credentials from the Helm values: admin / aiops)
curl -s -u admin:aiops http://127.0.0.1:13000/api/search?type=dash-db
curl -s -u admin:aiops http://127.0.0.1:13000/api/dashboards/uid/edap-http-health
```

The API reports `meta.provisioned: true`, `meta.folderTitle: "General"` and the
expected panel counts (25 / 18 / 24 / 20). If the sidecar is running but a
dashboard is stale, force the reload (or restart Grafana — file-provisioned
boards are re-read, no data is lost):

```bash
curl -s -u admin:aiops -X POST \
  http://127.0.0.1:13000/api/admin/provisioning/dashboards/reload
# only if that is not enough:
kubectl -n monitoring rollout restart deploy/monitoring-grafana
kubectl -n monitoring rollout status deploy/monitoring-grafana --timeout=180s
```

Grafana and Prometheus port-forwards are separate host processes and do not
survive a Docker Desktop / kind restart. Restart them when needed:

```bash
kubectl -n monitoring port-forward --address 127.0.0.1 svc/monitoring-grafana 13000:80
# optional, for manual PromQL checks:
kubectl -n monitoring port-forward --address 127.0.0.1 svc/monitoring-kube-prometheus-prometheus 19090:9090
```

Then open `http://127.0.0.1:13000/d/<uid>/` (login `admin` / `aiops` for this
local-dev cluster). The dashboards also link to each other from their top
navigation bar.

## Live evidence

All observations below are from the current cluster on 2026-12-18 (UTC),
against the real host-run services. The load generator was the real
`scripts/http_load.py`; no metric was written by hand.

### 1. Retry-storm load (fault-http, `:9105`)

Before the load, `fault-http` was in `retry_storm` mode (it had been left there
by the earlier acceptance work) and the counters already included earlier runs;
the **deltas** below are from this load only.

```bash
# mode was already retry_storm; load for 120 s at ~10 req/s
python scripts/http_load.py --url http://127.0.0.1:9105/api --rate 10 --duration 120 --concurrency 4
```

`http_load.py` summary (`logs/tmp/grafana-http-load.log`, gitignored; reproduce
with the command above):

```json
{
  "url": "http://127.0.0.1:9105/api",
  "target_rate": 10.0,
  "concurrency": 4,
  "duration_seconds": 120.12,
  "requests": 1176,
  "achieved_rps": 9.79,
  "status_counts": { "500": 1176 },
  "errors": {}
}
```

| Prometheus observation (`instance="host.docker.internal:9105"` unless noted) | Before (14:38:06) | During (14:38:43) | Settled (14:40:49) | Delta / reading |
|---|---:|---:|---:|---|
| `edap_http_requests_total{route="/api",code="500"}` | 723 | 911 | **1899** | **+1176** = all load requests |
| `edap_http_requests_total{route="/backend",code="500"}` | 2892 | — | **7596** | **+4704** = 4 × 1176 |
| `edap_http_upstream_retries_total{route="/api"}` | 2169 | — | **5697** | **+3528** = 3 × 1176 |
| `/api` 5xx ratio (1m, alert formula) | 0 | **1.0** | 1.0 → 0 at 14:41:16 | **100%** during the load; 0 after the 1m window drained |
| Backend calls per `/api` request (1m) | — | — | **4.00** | retry-storm amplification confirmed |
| `edap_gateway_events_produced_total{type="http_5xx"}` (gateway `:9101`) | 1 | **2** | 2 | **+1** new `http_5xx` event |
| `edap_gateway_webhook_requests_total{result="accepted"}` (gateway `:9101`) | 385 | **386** | 889 | +1 at the alert; repeated/other fault alerts followed |
| `edap_aggregator_incidents_produced_total` (aggregator `:9102`) | 4 | **5** | 6 | **+1** during the load; another fault event took it to 6 by 14:40:49 |

`KubeHTTP5xxFault` behaviour (same formula as the board's ratio stat/panel):

- `activeAt` **14:38:26** — firing during the load (`state=firing` at 14:38:43);
- fresh `http_5xx` event: gateway `events_produced{type="http_5xx"}` **1 → 2**
  and webhook accepted **385 → 386** in the same 14:38:43 poll;
- aggregator incidents **4 → 5** in that poll (end-to-end
  Alertmanager → gateway → Kafka → aggregator confirmed);
- rule back to `inactive` at 14:41:16; removed from `/api/v1/alerts` by
  14:41:41.

The 5xx board screenshot was captured **mid-load** (14:39:07–14:39:18 UTC) and
shows: 5xx ratio **100.0%**, 5xx responses/5m **3K**, API rate **9.78 req/s**,
backend attempts/1m **2K**, backend calls per `/api` request **4.00**, upstream
retries/1m **2K**, request duration P95 **4.800 ms**, fault-http target **UP**,
with the 5xx ratio and retry/backend spikes at the right edge of the charts.

### 2. Pipeline and Kafka boards (real data, live alerts + load)

The kind cluster also had real fault alerts firing in the `faults` namespace
throughout (`KubePodPendingFault`, `KubePodCrashLoopFault`,
`KubePodImagePullFault`, `KubePodOOMKilledFault`, `KubePVCPendingFault`), so the
gateway/aggregator path was continuously receiving real Alertmanager webhooks
in addition to the 5xx load. Values seen in the captured screenshots
(14:38:46–14:39:30 UTC):

- Pipeline: Webhook accepted **386**, Events produced **350**, Incidents
  produced **5**, Processed **5**, Duplicates **300** (repeated fault alerts
  deduplicated), Alerts ignored **39**, Events/5m **316**, Incidents/5m
  **5.26**, Retries **0**, Dead letters **0**, consumer lag **0** at capture
  time; the lag chart shows a real spike to **101** on partition 1 at
  ~14:35–14:36 UTC; aggregator P95 processing latency shows real values
  (processed ≈ 5 ms, duplicate ≈ 25 ms).
- Kafka: Total/Max lag **0** at capture time, lag exporter target **UP**, lag
  poll errors **1** (real non-zero counter), lag chart spike **101** on
  partition 1, gateway event rate by type up to ~**2 events/s**, aggregator
  outcomes rate up to ~**2 events/s**, incidents rate up to ~**2 incidents/s**,
  retries/DLQ **0** in the window. The pending-T3 text panel renders in full.
- Prometheus cross-checks after the capture:
  - `max_over_time(edap_consumer_lag{group="aggregator",topic="raw_events"}[45m])`
    → partition 0: **0**, partition 1: **101**, partition 2: **1**; the 101
    samples are at **14:35:16–14:36:31 UTC**;
  - `edap_consumer_lag` is back to **0** on all three partitions (14:41:16);
  - `edap_aggregator_lag_poll_errors_total{instance="...:9103"}` = **1**
    (non-zero real counter; one poll error is non-fatal);
  - the lag exporter target (`up{job="edap-go-services",instance="...:9103"}`)
    = **1**.

### 3. vLLM and tool-service (honest gaps, no fake data)

- `count({__name__=~"vllm:.*"}) or vector(0)` → **0**; every vLLM query returns
  0 series. The vLLM screenshot shows "No data" on all data panels and the
  wiring-status stat at 0. No mock/seed metrics exist (checked the JSON: no
  synthetic series or static values).
- `host.docker.internal:9104` is not a Prometheus target (`up` has only
  `:9101`, `:9102`, `:9103`, `:9105` under `edap-go-services`), and no
  `edap_tool_*` series are in Prometheus. The tool-service is alive and exposes
  real metrics directly, e.g. at 14:41 UTC:
  `edap_tool_requests_total{code="OK",method="CalculateCapacity"} 15`,
  `edap_tool_requests_total{code="InvalidArgument",method="DescribeKubernetes"} 2`,
  `edap_tool_duration_seconds_count{method="QueryPrometheus"} 37`. The HTTP
  board therefore shows no tool panels and includes a pending-scrape text
  panel instead.

### 4. Dashboard provisioning and render verification

- `kubectl apply -f deploy/grafana/` → `edap-http-health-dashboard created`,
  `edap-kafka-consumer-dashboard created`, `edap-pipeline-dashboard configured`,
  `edap-vllm-serving-dashboard created`.
- Sidecar logs show `Writing /tmp/dashboards/edap-*.json` and
  `sidecar-reload: POST http://localhost:3000/api/admin/provisioning/dashboards/reload: 200 OK`
  for every board.
- Grafana API (`/api/dashboards/uid/<uid>`) at 14:41 UTC:
  all four `provisioned=true`, `folderTitle=General`, versions
  4 / 2 / 2 / 2, panel counts 25 / 18 / 24 / 20.
- `scripts/screenshot_boards.py --strict` captured all four boards at
  1600 px width with **no `/api/ds/query` error responses and no panel-error
  markers**; the only "No data" panels are the expected vLLM ones. It also
  checks each board URL and logs any query/panel errors.
- PromQL sanity check: every target expression in the four JSON files was
  executed against Prometheus at 14:03 UTC; all returned `status=success`
  (vLLM returned 0 series, as expected).

### 5. Cleanup state

- `fault-http` was reset with
  `POST http://127.0.0.1:9105/admin/mode?mode=ok` right after the load and
  verified `{"mode":"ok"}` at 14:40:49 and again at 14:41:41 UTC. It is **not**
  left in `retry_storm`.
- No load generator is running.
- No Grafana admin password, Helm values, scrape config, alert rule, README,
  Go/Python code, Compose file or `.env*` was changed.
- Nothing was committed or pushed; all changes are in the working tree.

## Gaps and known limitations

### Kafka broker / JMX runtime — pending T3

- **Gap:** no Kafka broker or JMX exporter is scraped. `up`/series only include
  the `edap-go-services` host targets; there are no `kafka_server_*`,
  `kafka_controller_*`, `kafka_log_*`, `kafka_network_*` or consumer-group
  coordinator series in Prometheus (checked `/api/v1/label/__name__/values`
  and `up`).
- **Handling:** board 2 contains **no broker panels**. Its last row
  ("Kafka broker / JMX runtime — PENDING T3") is a text panel that says so and
  lists what is available today (consumer lag from the lag exporter plus
  gateway/aggregator counters). No query or panel pretends to have broker data.
- **To close:** deploy/configure a Kafka JMX exporter and add it as a scrape
  target, then add broker panels (under-replicated partitions, request
  latency, log size, controller state) under that row. Tracked as a T3 item in
  `docs/roadmap.md`; no Helm/scrape changes were made here.

### vLLM metrics — pending wiring

- **Gap:** vLLM is not running or scraped; `count({__name__=~"vllm:.*"})` = 0.
  `VLLMTTFTDegradation` and the TTFT fault scenarios are also pending.
- **Handling:** board 4 is complete and ready but intentionally shows
  "No data"; the intro, title, tags and wiring-status section all state this.
  No mock metrics were added.
- **To close:** run vLLM with `/metrics`; add the target to
  `additionalScrapeConfigs` (or a dedicated `vllm` job); confirm
  `count({__name__=~"vllm:.*"}) > 0`; add the alert rule and run the TTFT
  scenarios. If the vLLM version uses renamed metric families, adjust the
  queries (see the caveat above).

### tool-service (`:9104`) — pending scrape

- **Gap:** `cmd/tool-service` exposes `:9104`, but the `edap-go-services` scrape
  job only lists `:9101`, `:9102`, `:9103`, `:9105`, so
  `edap_tool_requests_total{method,code}` and
  `edap_tool_duration_seconds_{bucket,sum,count}` never reach Prometheus.
- **Handling:** board 3 does not plot tool-service data (it would be empty and
  could be mistaken for a fault); a pending-scrape text panel explains the gap.
  Verified directly on `:9104` that the metrics exist and are non-zero.
- **To close:** add `host.docker.internal:9104` to `additionalScrapeConfigs`
  (Helm values) and upgrade the Prometheus release, then add
  `edap_tool_requests_total` / `edap_tool_duration_seconds` panels to board 3.
  Helm values and scrape config were out of scope for this task.

### Other notes

- **Folder:** all four boards live in the General folder because the Helm
  chart's provider uses `folder: ''` (`foldersFromFilesStructure: false`).
  Moving them to a dedicated folder requires changing the Helm/provider
  configuration; filenames and UIDs are stable so that is a non-breaking
  follow-up.
- **Kind control-plane targets:** unrelated to these boards, the kind cluster
  reports some control-plane scrape targets down (`kube-etcd`, `kube-proxy`,
  `kube-controller-manager`, `kube-scheduler`) and the stock Kubernetes /
  `TargetDown` alerts fire. None of the EDAP boards depend on those targets;
  this is noted so it is not mistaken for a dashboard problem.
- **Counter resets:** the aggregator's counters had reset before the evidence
  capture (totals are since process start). The lag spike to 101 at
  14:35–14:36 was observed during a burst of real fault events; charts use
  `rate()`/`increase()`, which handle counter resets.
- **Alert lifecycle:** `KubeHTTP5xxFault` stayed in Alertmanager briefly during
  resolution after the 1m ratio window drained; the Prometheus rule went
  `inactive` at 14:41:16 and the alert cleared from `/api/v1/alerts` by
  14:41:41. No action is needed.
- **Screenshots are point-in-time:** the committed images were captured during
  the 14:38–14:40 UTC load (and live fault alerts). Re-running the capture
  later without traffic will show zeros/No data for the 5xx panels; regenerate
  with the load + `screenshot_boards.py` if fresh evidence is needed.
- **Windows disk tip:** on this machine the C: drive is nearly full; Playwright
  creates its temporary Edge profile under `TMP`/`TEMP`. Set both to a folder
  on the repo drive (e.g. `logs\tmp`) before running the screenshot script.
  `logs/` is gitignored. Screenshots and dashboards are written under the repo
  (I:), not C:.
- **Playwright full-page quirk:** in headless Edge/Chromium a Playwright
  `full_page=True` screenshot of these tall Grafana boards came out with blank
  panel bodies (DOM text was present). `scripts/screenshot_boards.py` instead
  auto-sizes the viewport to the rendered dashboard height and takes a normal
  viewport screenshot; this renders every panel correctly. (`scripts/screenshot_grafana.py`
  is kept as the original single-board helper and was not modified.)
- **Grafana admin password and datasource** are unchanged (`admin` / `aiops` in
  the Helm values; Prometheus datasource UID `prometheus`).

## Restore, regenerate and maintain

### Restore the dashboards

1. Check the generated ConfigMaps are in sync with the JSON:
   `python deploy/grafana/build_dashboards.py --check`.
2. Apply: `kubectl apply -f deploy/grafana/`.
3. Wait ~10–30 s; verify with the sidecar file list / logs and
   `/api/search?type=dash-db`. If the sidecar is not picking up the files,
   force a provisioning reload (`POST /api/admin/provisioning/dashboards/reload`)
   or `kubectl -n monitoring rollout restart deploy/monitoring-grafana` and
   re-check. The dashboards are file-provisioned, so a Grafana restart does not
   lose them.
4. If a board was deleted from ConfigMaps or the cluster, just re-apply; the
   sidecar recreates the file and reloads provisioning. If a ConfigMap is
   removed, its dashboard is removed on the next provider sync
   (`disableDeletion: false`), so deleting a CM is not a way to "hide" a board —
   delete the JSON from the source/ConfigMap deliberately if that is intended.
5. To restore from Git once these changes are committed (the task did not
   commit): restore `deploy/grafana/`, `scripts/screenshot_boards.py`,
   `docs/grafana.md` and `docs/images/grafana-*.png` from the commit and
   re-apply; no Grafana database state is needed because provisioning is
   file-based.

### Change a board

1. Edit the JSON in `deploy/grafana/dashboards/` (or the authoring source, if
   you keep one); keep `uid` equal to the file stem.
2. Run `python deploy/grafana/build_dashboards.py`; run `--check` to confirm.
3. `kubectl apply -f deploy/grafana/`; wait for the sidecar reload; verify in
   Grafana. Bump nothing manually — the dashboard `version` field can stay at 1;
   Grafana tracks provisioned versions internally.
4. Re-capture screenshots if the layout changed.

### Regenerating screenshots

Prerequisites: `.venv` with Playwright (already present) and system Edge.
Dashboard ConfigMaps applied; Grafana port-forward up at `127.0.0.1:13000`.

```powershell
# from the repo root (PowerShell); .venv already has playwright
$env:GRAFANA_PASSWORD = "aiops"
$env:TMP  = "I:\DATA\学习\个人项目\event-driven-agent\logs\tmp"
$env:TEMP = $env:TMP
.venv\Scripts\python.exe scripts/screenshot_boards.py --strict
```

```bash
# POSIX-equivalent flags
GRAFANA_PASSWORD=aiops .venv/Scripts/python.exe scripts/screenshot_boards.py \
  --url http://127.0.0.1:13000 --from now-30m --to now --strict
```

Useful flags: `--only edap-http-health` (one board), `--out-dir <dir>`,
`--from now-15m` / `--to now`, `--wait-ms` (default 5000), `--channel chrome`,
`--width`/`--height` (base viewport 1600×1000; height is auto-grown to the
dashboard). `--strict` makes the script exit non-zero if a board has a
`/api/ds/query` error or a panel-error marker. Without a `--out-dir` the images
go to `docs/images/grafana-edap-*.png`, overwriting the committed screenshots.

To reproduce the 5xx evidence, run a short retry-storm load first, then capture,
then **always reset to `ok`**:

```bash
# set mode, run load (~2 min), capture, reset
curl -s -X POST 'http://127.0.0.1:9105/admin/mode?mode=retry_storm'
python scripts/http_load.py --url http://127.0.0.1:9105/api --rate 10 --duration 120
# (in another shell, while the load is running: run scripts/screenshot_boards.py)
curl -s -X POST 'http://127.0.0.1:9105/admin/mode?mode=ok'
curl -s 'http://127.0.0.1:9105/admin/mode'   # expect {"mode":"ok"}
```

## Files in this change set

| Path | Status | Purpose |
|---|---|---|
| `deploy/grafana/dashboards/edap-pipeline.json` | modified (extended preview board) | Board 1 — overview |
| `deploy/grafana/dashboards/edap-kafka-consumer.json` | new | Board 2 — Kafka & consumer lag |
| `deploy/grafana/dashboards/edap-http-health.json` | new | Board 3 — HTTP 5xx & API health |
| `deploy/grafana/dashboards/edap-vllm-serving.json` | new | Board 4 — vLLM (pending wiring) |
| `deploy/grafana/edap-pipeline-dashboard.yaml` | modified | Generated ConfigMap for board 1 |
| `deploy/grafana/edap-kafka-consumer-dashboard.yaml` | new | Generated ConfigMap for board 2 |
| `deploy/grafana/edap-http-health-dashboard.yaml` | new | Generated ConfigMap for board 3 |
| `deploy/grafana/edap-vllm-serving-dashboard.yaml` | new | Generated ConfigMap for board 4 |
| `deploy/grafana/build_dashboards.py` | new | JSON → ConfigMap generator + `--check` |
| `scripts/screenshot_boards.py` | new | Playwright/Edge capture + strict query check for all 4 boards |
| `docs/images/grafana-edap-pipeline.png` | replaced | New overview screenshot (README image) |
| `docs/images/grafana-edap-kafka-consumer.png` | new | Kafka board screenshot |
| `docs/images/grafana-edap-http-health.png` | new | HTTP 5xx board screenshot (during load) |
| `docs/images/grafana-edap-vllm-serving.png` | new | vLLM pending board screenshot |
| `docs/grafana.md` | new | This document |

Out of scope and untouched: `README.md`, `deploy/helm/**`, `alerts/**`,
`python/**`, `cmd/**`, `internal/**`, `deploy/compose.yml`, `faults/**`,
`runbooks/**`, `scenarios/**`, `.env*`, Grafana admin credentials, and any
cluster/Helm values. (The workstream made no commits; root committed the boards
and screenshots in `5364f39`/`06e85ba`; the SLO board was committed in `086cb41`.)
