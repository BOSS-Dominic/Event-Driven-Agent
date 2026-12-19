# Platform Alert: PlatformAggregatorRetryErrors

**Rule:** `alerts/platform-rules.yaml` group `platform-self` -> `PlatformAggregatorRetryErrors`
(`for: 1m`, `severity: warning`, `component: aggregator`).

```promql
sum(increase(edap_aggregator_retries_total{job=~"edap-go-services|edap-aggregator"}[5m])) > 2
```

## What it means

The aggregator retried processing more than twice in 5 minutes (sustained for
1 minute). `edap_aggregator_retries_total` increments once per retry attempt in
`internal/aggregate` (after the backoff, before the next attempt); a retry
happens when `process` returns a retryable error:

- Redis `IsProcessed` / `MarkProcessed` / `IsWindowSeen` / `MarkWindowSeen`
  fails (Redis down/unreachable/slow), or
- producing the incident to the `incidents` topic fails (Kafka produce error).

One transient retry is tolerated by design (the threshold is `> 2`). When the
dependency stays unhealthy, records exhaust `RETRY_MAX_ATTEMPTS` (3) and are
dead-lettered — `PlatformAggregatorDLQGrowth` follows. `attempts` in the DLQ
envelope distinguishes retry exhaustion from poison records.

This is a *different* signal from `PlatformAggregatorStalled`: here records are
being attempted and failing; a stall means nothing is being attempted while lag
grows.

## Diagnosis

1. Confirm the retry increase and compare with DLQ growth:

   ```powershell
   $env:NO_PROXY='127.0.0.1,localhost'
   curl.exe -s --get "http://127.0.0.1:19090/api/v1/query" --data-urlencode 'query=sum(increase(edap_aggregator_retries_total{job=~"edap-go-services|edap-aggregator"}[5m]))'
   curl.exe -s --get "http://127.0.0.1:19090/api/v1/query" --data-urlencode 'query=sum(increase(edap_aggregator_dead_letters_total{job=~"edap-go-services|edap-aggregator"}[5m]))'
   ```

2. Read the aggregator log for the underlying error (each failed attempt logs
   `event processing failed` with `event_id`, `fingerprint`, `attempt`,
   `max_attempts`, `error`):

   ```powershell
   docker logs edap-aggregator-1 --since 15m 2>&1 | Select-String 'event processing failed|retries exhausted|dead-letter'
   ```

   Typical errors: `check idempotency: redis ...` (Redis connectivity),
   `produce incident: ...` (Kafka produce), `mark window: ...` (Redis).

3. Test the dependencies from the aggregator's point of view:
   - Redis: `docker exec edap-redis redis-cli PING`, `docker ps` for
     `edap-redis`, `docker logs edap-redis --since 10m`, Redis latency/memory.
   - Kafka: `docker ps` for `edap-kafka`, broker metrics `kafka_brokers`,
     `up{job="kafka-exporter"}`, `kafka_topic_partition_under_replicated_partition`,
     `docker logs edap-kafka --since 10m`.
   - Check the aggregator's health: `curl.exe -s http://127.0.0.1:9102/metrics |
     Select-String 'edap_aggregator_'` (retries, dead letters, lag poll errors).

4. Correlate with other alerts: `PlatformAggregatorDLQGrowth` (retries already
   exhausting), `KafkaExporterDown` (Kafka metrics blind),
   `KafkaBrokerNoActiveBrokers`, `KubeKafkaConsumerLagFault` (backlog).

## Response

- **Redis outage:** restore Redis (`docker compose -f deploy/compose.yml up -d
  redis` after checking logs; do not wipe the `redis-data` volume — it carries
  the idempotency/window keys). The aggregator retries in-process; once Redis is
  back, the current record succeeds and the retry counter stops. Verify no new
  DLQ records and lag drains.
- **Kafka produce outage:** see `runbooks/kafka/kafka-operations.md`; check the
  broker, disk, KRaft logs and the `incidents` topic. Do not restart Kafka
  blindly.
- **Do not restart the aggregator to "clear" the alert** unless it is actually
  stuck: a restart re-seeks/redelivers in-flight records (at-least-once) and
  resets its process metrics; the deterministic event/incident ids protect
  duplicates, but you lose the in-memory retry context and the evidence.
- **If retries already dead-lettered records:** follow
  `runbooks/operations/platform-aggregator-dlq-growth.md`; replay with
  `cmd/dlq-replay` after the dependency is healthy.

## Evidence to capture

- Retry increase value and time window; matching DLQ increase.
- Aggregator `event processing failed` lines with error strings, event ids and
  attempt numbers; `record moved to dead_letter` if any.
- Dependency state: Redis `PING`/logs, Kafka `kafka_brokers`, exporter `up`,
  broker logs.
- Recovery: last failed attempt timestamp, first successful processed outcome,
  retries back to 0 increase over 5m, alert resolved.

## Verification / resolution

The alert resolves when `increase(retries[5m]) <= 2` for a full evaluation
(`for: 1m`). Confirm the aggregator is processing again
(`sum(rate(edap_aggregator_events_processed_total[2m])) > 0` when traffic is
present), lag is 0, and no new dead letters appeared.

## Trigger status

**Loaded-only in Tier 2.** Triggering requires a dependency failure (Redis or
Kafka produce) visible to the host aggregator; not exercised live to avoid
disturbing the live pipeline. The rule evaluates `health=ok`, `state=inactive`.
A future drill could pause Redis for ~15s while producing a small batch, or use
fault-injection on the broker; document what was affected first.

## Related

- `runbooks/operations/platform-aggregator-dlq-growth.md`
- `runbooks/operations/platform-aggregator-stalled.md`
- `runbooks/kafka/kafka-operations.md`
- `runbooks/kafka/consumer-lag.md`
