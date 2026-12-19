# Kafka Consumer Lag Runbook

## Symptoms and alerts

The aggregator consumer group is falling behind on `raw_events`, or has stopped
consuming. The alert `KubeKafkaConsumerLagFault` fires when
`sum(edap_consumer_lag{group="aggregator",topic="raw_events"}) > 100` for 30
seconds. The metric is exposed by the independent `lag-exporter` process
(`:9103`) and scraped by Prometheus.

Why the separate exporter matters: `edap_consumer_lag` is still visible when
the aggregator itself is down or paused, which is exactly the failure mode this
alert must detect. Do not use an aggregator-internal metric as the only source
of truth for consumer lag.

**Liveness first (required).** Before calling this a slow consumer, query
`up{job="edap-go-services",instance="host.docker.internal:9102"}` (the aggregator
target). `0` means the consumer process is down -> Variant B. `1` means it is
running -> check whether it is keeping up (Variant A). Do **not** infer liveness
from `rate(edap_aggregator_events_processed_total[5m])`: that 5-minute rate can
remain non-zero for minutes after a process stops and is not proof of a live
consumer. Also check whether lag is still growing or draining, and quote the
`up` value in the diagnosis.

## Variant A: slow consumer

The aggregator is alive and committing offsets, but processing is slower than
the incoming event rate. The lag climbs while the consumer is running. Causes
include a burst of events, slow Redis/Kafka operations, retry backoff on
downstream failures, or CPU throttling of the aggregator.

### Diagnosis steps

1. `query_metrics('sum(edap_consumer_lag{group="aggregator",topic="raw_events"})')`
   — confirm lag above the threshold and look at the trend.
2. `query_metrics('sum by (partition) (edap_consumer_lag{group="aggregator",topic="raw_events"})')`
   — check whether lag is concentrated on one partition (hot key) or spread.
3. `k8s_logs` / `docker logs` for the aggregator (host-run Compose service) —
   look for retry backoff, Redis errors, or DLQ growth.
4. `query_metrics('sum by (outcome) (rate(edap_aggregator_events_processed_total[5m]))')`
   — confirm the processing rate is below the produced rate.
5. `search_runbook("consumer lag slow consumer aggregator backlog edap_consumer_lag")`.

### Resolution

Scale the consumer (the Helm/KEDA path can scale from lag), reduce retry
pressure, or slow the producer. Scaling is a proposed action and requires human
approval. If the backlog is bounded, allow it to drain while watching lag and
DLQ.

## Variant B: consumer down

The aggregator is stopped/crashed or its consumer group has no active members.
Lag keeps growing because the lag-exporter continues to report committed
offsets while new events accumulate. The alert fires the same way; the
difference is that the consumer is absent, not slow.

### Diagnosis steps

1. `query_metrics('up{job="edap-go-services",instance="host.docker.internal:9102"}')`
   — **`up == 0` is the primary evidence for Variant B** (consumer down).
   `query_metrics('up{job="edap-go-services"}')` shows the other EDAP targets
   still up, isolating the outage to the aggregator.
2. `query_metrics('sum(edap_consumer_lag{group="aggregator",topic="raw_events"})')`
   — confirm the lag and that `edap_consumer_lag` still reports samples; with
   the consumer down the lag stays elevated or keeps growing.
3. Check the aggregator process/pod state:
   - Compose: `docker compose -f deploy/compose.yml ps aggregator`
   - Kubernetes: `kubectl -n edap get pods -l app=aggregator` or
     `k8s_describe(kind="pod", namespace="edap", name="<aggregator-pod>")`.
4. `search_runbook("consumer lag consumer down aggregator stopped edap_consumer_lag")`.

### Resolution

Restart or reschedule the consumer; verify the group rejoins and the backlog
drains. Do not reset offsets or delete the group unless the incident explicitly
calls for replay; replay is a separate, approved operation.

## Kafka operations quick reference

```bash
# Describe the aggregator group, committed offsets and current lag
docker compose -f deploy/compose.yml exec kafka \
  /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group aggregator

# Inspect topic offsets / partitions
docker compose -f deploy/compose.yml exec kafka \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic raw_events
```

The aggregator uses manual offset commits (`CommitInterval: 0`): offsets are
committed only after a record is settled. Killing a consumer is therefore safe
for at-least-once delivery, but the incident is not resolved until the backlog is
drained and lag returns below the alert threshold.

## Evidence checklist

Quote the lag value and whether the consumer is alive or absent. A diagnosis that
only says "Kafka is slow" without a lag value or consumer-state observation is
not acceptable.
