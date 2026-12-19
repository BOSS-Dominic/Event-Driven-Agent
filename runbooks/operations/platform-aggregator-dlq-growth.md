# Platform Alert: PlatformAggregatorDLQGrowth

**Rule:** `alerts/platform-rules.yaml` group `platform-self` -> `PlatformAggregatorDLQGrowth`
(`for: 0s`, `severity: warning`, `component: aggregator`).

```promql
sum(increase(edap_aggregator_dead_letters_total{job=~"edap-go-services|edap-aggregator"}[5m])) > 0
```

## What it means

The aggregator has dead-lettered at least one `raw_events` record in the last
5 minutes. `edap_aggregator_dead_letters_total` increments in two cases:

1. **Poison record** — `model.ParseEvent` fails (invalid JSON, missing required
   field such as `occurred_at`, unsupported `schema_version`, invalid
   `severity`, ...). `attempts=0`; the original bytes/JSON are preserved in the
   `dead_letter` envelope.
2. **Retry exhaustion** — processing failed `RETRY_MAX_ATTEMPTS` (3) times
   (Redis idempotency/window error or incident produce failure). `attempts=3`;
   see `PlatformAggregatorRetryErrors` for the preceding retries.

Dead-lettering is not silent loss: the record is in the `dead_letter` topic
(1 partition) and the source offset is committed. It will not create an
incident until it is repaired/replayed. The metric is registered by every Go
service and stays 0 there; only the aggregator (host `job="edap-go-services"`,
instance `host.docker.internal:9102`, or kind `job="edap-aggregator"`) can
increment it.

The rule is intentionally sensitive (`> 0`, no `for:`): in normal operation
dead letters should be zero, and a single poison event from a new producer is
worth investigating before the DLQ grows.

## Diagnosis

1. Confirm the alert and the size of the increase:

   ```powershell
   $env:NO_PROXY='127.0.0.1,localhost'
   curl.exe -s --get "http://127.0.0.1:19090/api/v1/query" --data-urlencode 'query=sum(increase(edap_aggregator_dead_letters_total{job=~"edap-go-services|edap-aggregator"}[5m]))'
   curl.exe -s "http://127.0.0.1:19090/api/v1/alerts" | Select-String 'PlatformAggregatorDLQGrowth'
   ```

   If you need the current counter itself:
   `sum(edap_aggregator_dead_letters_total{instance="host.docker.internal:9102"})`.

2. Read the newest `dead_letter` envelope. `dead_letter` has one partition; its
   end offset is `kafka_topic_partition_current_offset{topic="dead_letter"}`.
   Read the last record (replace `N` with `end-1`):

   ```powershell
   docker exec edap-kafka /opt/kafka/bin/kafka-console-consumer.sh `
     --bootstrap-server kafka:9092 --topic dead_letter `
     --partition 0 --offset N --max-messages 1 --timeout-ms 10000
   ```

   Important fields: `source_topic` (`raw_events`), `partition`/`offset` (the
   source record), `consumer_group`, `attempts` (0 = poison, >0 = retry
   exhaustion), `error`, `failed_at`, `payload` (valid JSON preserved) or
   `raw_payload` (invalid bytes as a JSON string).

3. Read the aggregator logs around `failed_at`:

   ```powershell
   docker logs edap-aggregator-1 --since 15m 2>&1 | Select-String 'dead-letter|dead_letter|invalid event|retries exhausted|event processing failed'
   ```

   For a poison record expect `invalid event, dead-lettering` followed by
   `record moved to dead_letter` with the error text. For retry exhaustion
   expect three `event processing failed` warnings and then
   `retries exhausted, dead-lettering`.

4. Read the original source record to see the producer/payload:

   ```powershell
   docker exec edap-kafka /opt/kafka/bin/kafka-console-consumer.sh `
     --bootstrap-server kafka:9092 --topic raw_events `
     --partition <partition> --offset <offset> --max-messages 1 --timeout-ms 10000
   ```

   If it came through the gateway (`source=alertmanager`) the normalizer should
   always emit a valid event; a validation failure there is a gateway bug and
   should be reported with the payload.

5. Decide which case you have:
   - `attempts=0` + decode/validation error → **poison**. Fix the producer or the
     producer's payload. A one-off synthetic/typo record may be replayed after
     repair.
   - `attempts>0` → **retry exhaustion**. Check Redis (`docker exec edap-redis
     redis-cli PING`), the incident produce path, Kafka health, and
     `PlatformAggregatorRetryErrors`; the record may be replayable once the
     dependency is healthy.

6. Check whether the kind aggregator also dead-lettered anything
   (`job="edap-aggregator"`); it shares the broker but has its own metrics.

## Response

- **Fix the producer before replaying.** Replaying the same invalid payload
  unchanged will simply dead-letter again. For the documented drill payload
  (missing `occurred_at`) the replay tool repairs it by adding a fresh
  `occurred_at`.
- **Replay safely with `cmd/dlq-replay`** (read-only unless `--requeue`; the
  `dead_letter` topic is never modified):

  ```powershell
  go run ./cmd/dlq-replay --dlq-topic dead_letter --limit 1 --dry-run
  # after reviewing: replay with a NEW occurred_at so it lands in a fresh
  # aggregation window, and confirm an incident is produced:
  go run ./cmd/dlq-replay --dlq-topic dead_letter --limit 1 --requeue
  ```

  `--requeue` publishes to `raw_events` (default) with a fresh event_id /
  occurred_at; see `cmd/dlq-replay` and the reliability workstream for the
  duplicate/replay semantics. Replay one record at a time and watch the
  `incidents` topic and aggregator logs.
- **Do not delete `dead_letter` records** or reset offsets to hide the alert.
  The DLQ is the audit trail; the record should stay until intentionally
  replayed.
- **If a burst is ongoing:** check the producer(s) for a bad deploy/typo and
  the aggregator for upcoming retry exhaustion; consider pausing the producer
  rather than the aggregator.

## Evidence to capture

- Prometheus alert state, `activeAt`, `value`; the increase value and the
  counter before/after.
- The full `dead_letter` envelope(s) and the source record; error string.
- Aggregator log lines (`invalid event, dead-lettering`, `record moved to
  dead_letter`, or `retries exhausted`).
- Whether the record was replayed: tool output, new `raw_events` offset, new
  incident ID, and whether it then processed (`processed` outcome) or
  dead-lettered again.
- Resolution time: `increase(...[5m])` back to 0 and Prometheus/Alertmanager
  alert cleared (~5m after the last dead letter because the window is 5m).

## Verification / resolution

The alert is a 5-minute `increase` window with `for: 0s`, so it stays firing
until the dead letter has aged out of the window (~5 minutes after the last
dead letter) unless another occurs. Confirm:

```powershell
curl.exe -s --get "http://127.0.0.1:19090/api/v1/query" --data-urlencode 'query=sum(increase(edap_aggregator_dead_letters_total{job=~"edap-go-services|edap-aggregator"}[5m]))'
```

Value `0` and no active alert. If a replay produced an incident, confirm the
aggregator `processed` outcome increased and the incident is in the `incidents`
topic.

## Drill (live, 2026-12-19)

Triggered with `scripts/k6_platform_drill.py --mode dlq`:

- Poison record published to `raw_events` (key `platform-drill-20261219-120019`,
  `event_id=platform-poison-20261219-120019`, valid JSON deliberately missing
  `occurred_at`), producer exit 0.
- Host aggregator: `raw_events` p1 offset 10588 -> `invalid event,
  dead-lettering` / `record moved to dead_letter`, `error="event missing
  required fields: [occurred_at]"`, `attempts=0`; `dead_letter` offset 0 -> 1;
  `edap_aggregator_dead_letters_total` 0 -> 1; `increase(...[5m])` ~1.03.
- `PlatformAggregatorDLQGrowth` fired at **12:00:36Z** (`activeAt
  2026-12-19T12:00:36.325473639Z`, Prometheus value ~1.034); Alertmanager showed
  it `active` (`startsAt 12:00:36.325Z`) with `receivers: [{"name":"null"}]`
  (route unchanged; no incident was created).
- Resolved at **12:05:25Z** (Prometheus no alert, Alertmanager active 0) once
  the poison aged out of the 5-minute `increase` window.
- The first drill attempt's post-produce kafka-exporter poll hit a transient
  read timeout (script hardened to retry); the evidence was captured in
  `--reuse-dlq` mode from the same real poison (the dead-letter envelope and
  aggregator log lines are from 12:00:20Z). Full timeline/values:
  `eval/results/k6-alert-drills.json` / `.md`.
- The poison and dead-letter record are intentionally left in Kafka for
  traceability; replay them with `cmd/dlq-replay` if desired.

## Related

- `runbooks/operations/platform-aggregator-retry-errors.md` — retry exhaustion
  is the other DLQ source.
- `runbooks/operations/platform-aggregator-stalled.md` — a stalled consumer
  does not dead-letter by itself, but can precede retry exhaustion.
- `cmd/dlq-replay`, `scripts/reliability` — replay tool and reliability tests.
- `alerts/tier3-kafka-runtime.yaml` (`KafkaConsumerGroupLagHigh`,
  `KafkaExporterDown`).
