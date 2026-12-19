# Platform Alert: PlatformAggregatorStalled

**Rule:** `alerts/platform-rules.yaml` group `platform-self` -> `PlatformAggregatorStalled`
(`for: 1m`, `severity: warning`, `component: aggregator`).

```promql
(
  sum(edap_consumer_lag{group="aggregator",topic="raw_events"}) > 20
  and on()
  (
    (
      sum(increase(edap_aggregator_events_processed_total{job="edap-go-services",instance="host.docker.internal:9102"}[2m]))
      or on() vector(0)
    ) == 0
  )
)
```

## What it means

The host Compose aggregator (`group=aggregator`) has backlog (`raw_events` lag
> 20) and has settled **zero** records (processed + suppressed + duplicate) in
the last 2 minutes, held for 1 minute. That is a stall: the consumer is not
keeping up because it is dead, wedged, or unable to reach Redis/Kafka — not
merely because a burst arrived.

Why this is not a duplicate of the existing rules:

- `KubeKafkaConsumerLagFault` fires at lag > 100 for 30s on the same group. It
  is the *fault-scenario* alert; this one fires below that threshold (lag 21+)
  and only when processing has stopped, so a stuck consumer is caught before a
  fault page. If a real stall pushes lag above 100, both fire; that is
  intentional escalation, not duplication.
- `KafkaConsumerGroupLagHigh` covers the *kind* groups
  (`aggregator-k8s|agent-k8s|executor`) through kafka-exporter. The kind
  aggregator is scaled by KEDA and intentionally at 0 replicas when idle; its
  lag is not a stall. This alert is scoped to the host aggregator
  (`instance="host.docker.internal:9102"`), which should always be running.
- If the aggregator is fully down, `increase(edap_aggregator_events_processed_total
  ...)` has no recent samples; the `or on() vector(0)` keeps the no-processing
  side at 0, so the alert still fires (below lag 100) while the target
  `up{job="edap-go-services",instance="host.docker.internal:9102"}` is 0.

## Diagnosis

1. Confirm lag, lag per partition, and the absence of processing:

   ```powershell
   $env:NO_PROXY='127.0.0.1,localhost'
   curl.exe -s --get "http://127.0.0.1:19090/api/v1/query" --data-urlencode 'query=edap_consumer_lag{group="aggregator",topic="raw_events"}'
   curl.exe -s --get "http://127.0.0.1:19090/api/v1/query" --data-urlencode 'query=sum(rate(edap_aggregator_events_processed_total{instance="host.docker.internal:9102"}[5m]))'
   curl.exe -s --get "http://127.0.0.1:19090/api/v1/query" --data-urlencode 'query=up{job="edap-go-services",instance="host.docker.internal:9102"}'
   ```

   `edap_consumer_lag` comes from the separate lag-exporter (:9103); it stays
   available if the aggregator is down. If it is stale/absent, check
   `PlatformLagExporterDown`.

2. Check the consumer group's membership and committed offsets:

   ```powershell
   docker exec edap-kafka /opt/kafka/bin/kafka-consumer-groups.sh `
     --bootstrap-server kafka:9092 --describe --group aggregator
   ```

   No `CONSUMER-ID` / `HOST` in the rows means the aggregator has no live
   member. Offsets not advancing while `LOG-END-OFFSET` does = stuck.

3. Check the host aggregator process/logs:

   ```powershell
   docker ps -a --filter name=edap-aggregator
   docker logs edap-aggregator-1 --since 15m --tail 80
   curl.exe -s http://127.0.0.1:9102/metrics | Select-String 'edap_aggregator_|edap_consumer_lag'
   ```

   Look for Redis/Kafka connection errors, `event processing failed`, panic/
   restart lines, or a silent hang. `edap_aggregator_lag_poll_errors_total` and
   `PlatformAggregatorRetryErrors` help distinguish a dependency outage from a
   dead process.

4. Check dependencies: `docker exec edap-redis redis-cli PING`, `docker ps` for
   `edap-kafka`/`edap-redis`, broker metrics (`kafka_brokers`, exporter `up`),
   `docker logs edap-kafka --since 10m`.

5. Check what is in the backlog and whether poison/retry failures are involved:
   `PlatformAggregatorDLQGrowth`, `kafka-consumer-groups.sh --describe`
   `LAG`, and recent `raw_events` records (`kafka-console-consumer.sh`).

## Response

- **Dead/stopped aggregator:** start it (`docker compose -f deploy/compose.yml
  up -d aggregator`) after capturing logs. If it crash-loops, check Redis/Kafka
  connectivity, memory/disk, and the previous exit reason (`docker inspect
  edap-aggregator-1 --format '{{.State.ExitCode}} {{.State.Error}}'`).
- **Hung aggregator (process alive, offsets frozen):** first check Redis/Kafka;
  if both are healthy and it is still wedged, a bounded restart is reasonable
  (at-least-once redelivery; deterministic event/incident ids make duplicates
  safe, aggregator dedupes by `event_id` and window). Capture a goroutine dump
  or logs if available before restarting.
- **Redis/Kafka outage:** fix the dependency first; do not reset offsets or
  delete Redis keys (`edap:processed:*`/`edap:window:*`) — that would defeat
  idempotency and window suppression. The backlog drains once the aggregator
  can process again.
- **Do not reset the `aggregator` consumer-group offsets** to make lag zero:
  that would skip records permanently. If replay is needed after an incident,
  use the DLQ/replay workflow, not an offset reset on the live group.
- If lag is high but processing is happening, this alert does not fire; look at
  `KubeKafkaConsumerLagFault` (lag > 100) and capacity (`runbooks/operations/
  capacity-planning.md` is for vLLM capacity, not Kafka; for Kafka check the
  `aggregator` throughput and broker health).

## Evidence to capture

- Lag by partition before/during/after, per-group committed vs log-end offsets.
- Aggregator container state, exit code, logs around the stall; Redis/Kafka
  health; `up` target; processed increase.
- Whether `KubeKafkaConsumerLagFault` also fired; whether any DLQ growth
  occurred.
- Recovery: first processed record timestamp, lag back to 0, alert resolved.

## Verification / resolution

The alert resolves when either lag drops to <= 20 or the aggregator processes at
least one record in the 2-minute window (and stays clear for the 1-minute
`for:`). Confirm `increase(processed[2m]) > 0`, lag 0, and the aggregator's
`up` target 1.

## Trigger status

**Loaded-only in Tier 2.** A live trigger means stopping the host aggregator
while a small (<100) backlog exists, or breaking Redis; that would disturb the
live pipeline and was not done. The rule evaluates `health=ok`,
`state=inactive`. A safe-ish future drill: while no capture is running, produce
a small number of events directly to `raw_events` (e.g. 30, below the 100-lag
fault rule), stop `edap-aggregator-1` for ~3.5 minutes (alert fires after
lag>20 + no processing 2m + for:1m), then start it and confirm lag drains
without triggering `KubeKafkaConsumerLagFault`; note the agent pipeline is
stalled for that window.

## Related

- `runbooks/kafka/consumer-lag.md`
- `runbooks/operations/platform-lag-exporter-down.md`
- `alerts/k8s-fault-rules.yaml` (`KubeKafkaConsumerLagFault`)
- `alerts/tier3-kafka-runtime.yaml` (`KafkaConsumerGroupLagHigh`)
