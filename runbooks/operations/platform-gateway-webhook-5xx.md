# Platform Alert: PlatformGatewayWebhook5xx

**Rule:** `alerts/platform-rules.yaml` group `platform-self` -> `PlatformGatewayWebhook5xx`
(`for: 30s`, `severity: warning`, `component: gateway`).

```promql
(
  sum(rate(edap_gateway_webhook_requests_total{result=~"produce_error|internal_error"}[2m]))
  /
  clamp_min(sum(rate(edap_gateway_webhook_requests_total[2m])), 0.001)
) > 0.05
and
sum(increase(edap_gateway_webhook_requests_total{result=~"produce_error|internal_error"}[2m])) >= 3
```

## What it means

The gateway (`POST /webhook`) is failing 5xx-class requests. It has no
status-code metric; the handler result is the signal:

| `result` label | HTTP status | Meaning |
|---|---|---|
| `accepted` | 202 | all firing alerts in the notification were written to `raw_events` |
| `bad_request` | 400 / 413 | invalid Alertmanager payload or body too large (not a 5xx; not counted here) |
| `produce_error` | 503 | producing to `raw_events` failed; Alertmanager will retry |
| `internal_error` | 500 | a normalized event failed validation or could not be encoded (a bug) |

A 503 is deliberate back-pressure: the gateway does not acknowledge an event it
could not write. Alertmanager retries the notification, and because the
gateway derives `event_id` deterministically from `(fingerprint, startsAt,
status)`, a retried notification is deduplicated by the aggregator. Losing
events is therefore unlikely; a sustained 503 rate means the Kafka path or the
gateway's Kafka client is sick. The ratio guard (>5% of webhook requests) and
minimum count (>=3 in 2m) avoid paging for a single unlucky request.

## Diagnosis

1. Confirm the alert and split it by result in Prometheus:

   ```powershell
   $env:NO_PROXY='127.0.0.1,localhost'
   curl.exe -s "http://127.0.0.1:19090/api/v1/alerts" | Select-String 'PlatformGatewayWebhook5xx'
   curl.exe -s --get "http://127.0.0.1:19090/api/v1/query" --data-urlencode 'query=sum by (result) (rate(edap_gateway_webhook_requests_total[5m]))'
   curl.exe -s --get "http://127.0.0.1:19090/api/v1/query" --data-urlencode 'query=sum by (type) (increase(edap_gateway_produce_errors_total[5m]))'
   ```

2. Read the gateway metrics directly (host Compose gateway is `:9101`; the
   kind gateway is scraped as job `edap-gateway`):

   ```powershell
   curl.exe -s http://127.0.0.1:9101/metrics | Select-String 'edap_gateway_'
   ```

3. Check the gateway log for the exact failure (`produce raw event failed`
   means 503; `normalized event failed validation` / `failed to encode event`
   means 500):

   ```powershell
   docker logs edap-gateway-1 --since 15m 2>&1 | Select-String 'produce raw event failed|normalized event failed|failed to encode|invalid alertmanager'
   ```

4. Check the broker/key path the gateway uses (`kafka:9092` inside the Compose
   network): `docker ps` for `edap-kafka` (healthy), `docker logs edap-kafka
   --since 10m` (KRaft quorum, disk), Kafka runtime series
   `kafka_brokers`, `kafka_topic_partition_under_replicated_partition`,
   `up{job="kafka-exporter"}`, and `raw_events` offset growth:

   ```powershell
   curl.exe -s --get "http://127.0.0.1:19090/api/v1/query" --data-urlencode 'query=up{job="kafka-exporter"}'
   curl.exe -s --get "http://127.0.0.1:19090/api/v1/query" --data-urlencode 'query=sum(kafka_topic_partition_current_offset{topic="raw_events"})'
   ```

5. Compare accepted events with `raw_events` growth and aggregator outcomes.
   The `raw_events` growth should equal `edap_gateway_events_produced_total`
   delta (minus any other producers). Large accepted-vs-DLQ gaps are covered by
   `PlatformAggregatorDLQGrowth`, not by this alert.

6. Check who else is writing: Alertmanager retries a notification when the
   gateway returns 5xx, so a single broker hiccup can produce a burst of
   `produce_error` results. Look at the Alertmanager logs/UI for retries
   (`kubectl -n monitoring logs deploy/alertmanager-monitoring-kube-prometheus-alertmanager`).

## Response

- **Kafka broker down/unreachable:** restore the broker first (see
  `runbooks/kafka/kafka-operations.md`); do not restart `edap-kafka` blindly
  mid-write — inspect KRaft/quorum/disk logs first. `raw_events` has 3
  partitions/RF 1 on the dev broker; a broker restart is brief but the gateway
  will 503 while it is away. Verify the broker is healthy, the gateway resumes
  202s, Alertmanager retries stop, and lag drains with no DLQ growth.
- **Gateway misconfiguration / factory client failure:** check
  `KAFKA_BOOTSTRAP`/`RAW_TOPIC`/`METRICS_ADDR` in `deploy/compose.yml` and
  restart only the gateway container (`docker compose -f deploy/compose.yml
  restart gateway`); this is a bounded, single-service action.
- **500 internal_error:** treat as a code/data bug. Capture the log line and the
  offending payload from Alertmanager/raw_events, and do not silence the alert
  until the payload is understood. The gateway validates normalized events
  defensively; this path should be unreachable for valid Alertmanager payloads.
- **Invalid payloads (400/413):** these are not counted by this alert. Find the
  producer or Alertmanager config drift; do not raise the ratio threshold to
  hide it.

Any action that restarts production services should be proposed with evidence
and approved; the platform alerts do not themselves create incidents (see
Routing below).

## Evidence to capture

- Prometheus alert state (`pending`/`firing`), `activeAt`, `value`, and the
  `rate`/`increase` breakdown by `result` and `type`.
- Gateway log lines around the first failure; `docker ps` for `edap-gateway-1`
  and `edap-kafka`.
- Kafka health: `kafka_brokers`, exporter `up`, under-replicated/offline
  partitions, `raw_events` offsets before/after.
- Whether Alertmanager retried and whether any event was lost: compare
  `accepted` events, `raw_events` growth and aggregator outcomes
  (`run_is_lost` method in `docs/loadtest.md` / `scripts/k6_loadtest.py`).
- Recovery timestamps: first 202 after the incident, 5xx ratio back to 0, lag 0,
  alert resolved in Prometheus and Alertmanager.

## Verification / resolution

The alert resolves when 5xx results drop below both guards for a full
evaluation (`rate` window 2m, `for: 30s`). Confirm after recovery:

```powershell
curl.exe -s --get "http://127.0.0.1:19090/api/v1/query" --data-urlencode 'query=sum by (result) (rate(edap_gateway_webhook_requests_total[2m]))'
docker logs edap-gateway-1 --since 5m 2>&1 | Select-String 'produce raw event failed|normalized event failed'
```

No new 503s, `accepted` equals produced events, and `raw_events` growth matches
accepted events. If Alertmanager retried, confirm no new DLQ records
(`PlatformAggregatorDLQGrowth`).

## Trigger status

**Loaded-only in Tier 2.** Triggering a real 503 needs Kafka produce to fail
(stopping the broker or breaking the gateway→Kafka path); that was not done to
the live stack. The 300-event k6 load run (`docs/loadtest.md`) produced 300/300
HTTP 202, `accepted=300`, 0 503 and 0 5xx results, and the rule evaluates
`health=ok`, `state=inactive`.

## Related

- `runbooks/kafka/kafka-operations.md` — broker health/restart procedure.
- `runbooks/operations/platform-aggregator-dlq-growth.md` — poison/retry data.
- `docs/loadtest.md`, `docs/platform-observability.md`.
- `alerts/tier3-kafka-runtime.yaml` (`KafkaExporterDown`,
  `KafkaBrokerNoActiveBrokers`, `KafkaTopicPartitionOffline`).
