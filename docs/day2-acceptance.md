# Day 2 acceptance record — 2026-12-18

Environment: Windows 11, Docker Desktop 29.9.3, Go 1.27.5 (installed locally under
`%LOCALAPPDATA%\Programs\GoToolchain\Go\bin`, added to the user PATH), `kafka-go` +
`franz-go/kadm`, Redis 7. Kafka is the real `apache/kafka:3.9.0` KRaft broker in
Compose. **No mocks in the event chain below.** The input alerts were the
checked-in Alertmanager payloads (`scripts/examples/alertmanager-*.json`), posted
to the real gateway HTTP endpoint; the Kubernetes/Alertmanager source itself is
not yet exercised (kind is not installed in this environment).

## What was verified

### 1. Unit tests and build

```
$ go build ./...
$ go vet ./...
$ go test ./...
ok  .../cmd/aggregator       (consume loop: handle/commit retries, cancel)
ok  .../internal/aggregate   (idempotency, window, retries, DLQ, Redis failures)
ok  .../internal/gateway     (webhook status codes, deterministic IDs, partial failure)
ok  .../internal/model       (Alertmanager parsing, validation, incident IDs, DLQ)
ok  .../internal/store       (Redis markers/TTLs via miniredis)
```

Docker images build: `golang:1.27-alpine` build stage; runtime `alpine:3.21`.
(Go module downloads inside Docker use the Dockerfile's
`GOPROXY=https://goproxy.cn|https://proxy.golang.org|direct` because
`proxy.golang.org` was unreachable from the build container.)

### 2. Fresh Compose stack

```
$ docker compose -f deploy/compose.yml down -v
$ docker compose -f deploy/compose.yml up -d
```

- `edap-kafka`: healthy; topics `raw_events` (3 partitions), `incidents` (3),
  `actions` (3), `dead_letter` (1) created by `kafka-init`.
- `edap-redis`: healthy.
- `edap-gateway-1`, `edap-aggregator-1`, `edap-lag-exporter-1`: up; `/healthz`
  returns `ok`.

### 3. Duplicate delivery is suppressed

Posted `alertmanager-pod-pending.json` twice (two separate Alertmanager
deliveries, same payload -> same deterministic `event_id`):

```
post 1 => 202 {"accepted":1,"ignored":0}
post 2 => 202 {"accepted":1,"ignored":0}
```

- `raw_events` contained 2 records with the same `event_id`
  (`069521f6-8db0-57d8-8703-7d151be78c16`).
- `incidents` contained 1 record (window 10:00–10:05 UTC, `window_seconds=300`).
- Aggregator metrics:

```
edap_aggregator_events_processed_total{outcome="processed"} 1
edap_aggregator_events_processed_total{outcome="duplicate"} 1
edap_aggregator_incidents_produced_total 1
edap_aggregator_retries_total 0
```

### 4. Same fingerprint, next alert in the same window -> suppressed

Posted `alertmanager-pod-pending-again.json` (same labels, `startsAt`
10:02:00Z, so a new `event_id` in the same 10:00–10:05 window):

```
post => 202 {"accepted":1,"ignored":0}
edap_aggregator_events_processed_total{outcome="suppressed"} 1
edap_aggregator_incidents_produced_total 1   (unchanged)
```

A post with a different pod name (new fingerprint) created a second incident
(incident count stayed at 2 at that point).

### 5. Poison record -> dead_letter without retries

Produced `{broken-json` to `raw_events` with the Kafka console producer:

```json
{"schema_version":"1.0","failed_at":"2026-12-18T11:35:24.208912289Z","source_topic":"raw_events","partition":0,"offset":0,"consumer_group":"aggregator","attempts":0,"error":"decode event: invalid character 'b' looking for beginning of object key string","raw_payload":"{broken-json"}
```

`edap_aggregator_dead_letters_total 1`, `retries_total 0`. The original bytes
are preserved as a JSON string because they are not valid JSON.

### 6. Aggregator down -> lag -> restart -> no loss

```
$ docker compose -f deploy/compose.yml stop aggregator
# post a new alert (pod pending-cpu-lagcheck)
$ /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group aggregator
aggregator raw_events 2  ...  LAG 1 ...  -  -  -   # no active member
```

While the aggregator was down, the standalone lag exporter (**:9103**) kept
reporting the backlog:

```
edap_aggregator_lag_poll_errors_total 0
edap_consumer_lag{group="aggregator",partition="0",topic="raw_events"} 0
edap_consumer_lag{group="aggregator",partition="1",topic="raw_events"} 0
edap_consumer_lag{group="aggregator",partition="2",topic="raw_events"} 1
```

After `docker compose start aggregator`:

- the log shows `incident produced` for `pending-cpu-lagcheck`;
- the lag exporter reports 0 on all partitions again;
- `incidents` contains 3 records in total (2 earlier + 1 after restart).

This is the manual-commit / at-least-once path: nothing was committed while the
consumer was down, so the record was processed after restart. The earlier run
with the lag poller inside the aggregator also reproduced this, but the lag
metric disappeared while the aggregator was stopped; that is why the poller was
moved to its own process.

### 7. Consumer lag metric

`edap_consumer_lag{group,topic,partition}` is served by the lag exporter on
`:9103`, not by the aggregator, so it stays available exactly when the consumer
is the component that failed. It is computed via `kadm` from the group's
committed offsets and the partition end offsets. The same gauge is what the
`KubeKafkaConsumerLagFault` Prometheus rule reads (`sum(...) > 100` for 30s).

### 8. Malformed webhook is rejected and counted

Posting `{not-json` to the gateway returned `400` (not retried by Alertmanager)
and `edap_gateway_webhook_requests_total{result="bad_request"}` became 1.
Resolved alerts and alerts without `startsAt` are counted in
`edap_gateway_alerts_ignored_total` and not produced.

### 9. State persists across Compose restarts (volumes kept)

Kafka topic data is stored in the `edap_kafka-data` volume mounted at
`/var/lib/kafka/data` (the image's `/tmp/kafka-logs` is not image-owned; mounting
there fails with `java.nio.file.AccessDeniedException`), and Redis markers in
`edap_redis-data`.

- Fresh stack, post one alert -> `raw_events` has 1 record.
- `docker compose down` then `up -d` **without** `-v`: `raw_events` still has 1
  record and `incidents` still has 1 record.
- After the restart the aggregator's fresh process reports
  `incidents_produced_total 0` (it resumed from the committed offset and did not
  reprocess the already-acknowledged record); `edap_consumer_lag` (from the lag
  exporter on `:9103`) is 0 on all partitions.

Use `docker compose -f deploy/compose.yml down -v` to wipe both volumes for a
clean demo.

### 10. Aggregator metrics listener failure exits non-zero

Started a host aggregator with `METRICS_ADDR=:9101` (already bound by the
Compose gateway). It logged `metrics server failed, stopping consumer` and
exited with code 1 instead of continuing to consume without metrics or exiting
0. (Verified with the built `bin/aggregator.exe`.)

## Not verified in this record

- **kind + kube-prometheus-stack + real faults -> Alertmanager -> gateway.**
  `kind` is not installed yet; Day 0/1 cluster setup must be completed and the
  in-cluster webhook path verified (`host.docker.internal:18000`).
- **PVC Pending fault and the PVC/consumer-lag alert rules in Prometheus.**
  Manifests and rules are added; they need the kind cluster to be exercised.
- **Retry exhaustion -> DLQ against a real broker failure.** The retry/backoff
  and DLQ paths are covered by unit tests with a failing producer stub; the
  poison-message DLQ path was verified against the real broker.
- **Multi-replica aggregator rebalances.** Single-consumer stop/restart was
  verified; horizontal scaling and its commit-fencing caveats are not.
- **16-scenario / 192-run evaluation** (Day 7).

## Reproduce

All commands are in the README sections "Quick start", "Verify the event chain
by hand" and "Real Kubernetes alert path".
