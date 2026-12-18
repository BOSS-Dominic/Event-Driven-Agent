# Kafka Operations and Replay Runbook

## Topics and consumer groups

| Topic | Partitions | Purpose |
|---|---:|---|
| `raw_events` | 3 | Normalized alert events from the gateway |
| `incidents` | 3 | Aggregated incidents emitted by the aggregator |
| `actions` | 3 | Agent diagnoses + proposed actions for the executor |
| `dead_letter` | 1 | Records that failed processing after bounded retries |

Consumer groups: `aggregator` (Go), `agent` (Python diagnosis consumer),
`executor` (Go executor). `lag-exporter` only reads group metadata; it is not a
consumer group member and its process is independent of the aggregator.

## DLQ and replay

A record reaches `dead_letter` after the aggregator's bounded retry budget is
exhausted (or when it is malformed). Inspect the DLQ before replaying:

```bash
docker compose -f deploy/compose.yml exec kafka \
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic dead_letter --from-beginning --max-messages 5
```

Replay is an explicit operator action (a CLI/tool is provided in the repository
under `cmd/` when available). Replayed events keep their deterministic
`event_id`; the aggregator's Redis idempotency marker (`processed:<event_id>`)
prevents a duplicate incident if the original was already processed. When
replaying after a bug fix, verify the DLQ item's original offset/topic in the
payload and confirm the Redis marker policy before clearing anything.

## Reliability properties to preserve

- The aggregator uses manual offset commits (`CommitInterval: 0`); a record is
  committed only after it is settled (processed, suppressed, or dead-lettered).
- Killing an aggregator mid-batch must not lose events: uncommitted records are
  redelivered and the deterministic `event_id` + Redis marker dedupe them.
- Replaying the same event must be idempotent; duplicate incidents/actions are
  prevented by deterministic IDs (`incident_id`, `action_id`) plus Redis/Postgres
  markers.
- `edap_consumer_lag` is exposed by `lag-exporter` and must stay observable when
  the aggregator is down. Alert `KubeKafkaConsumerLagFault` fires above 100
  pending messages for 30 seconds.

## Duplicate and poison messages

- Duplicate delivery after a crash between "produce" and "mark" is expected in
  an at-least-once system; downstream uses deterministic incident/action IDs to
  upsert/dedupe.
- Malformed records are dead-lettered instead of blocking a partition.
- The Python agent consumer commits after producing an action; agent failures
  re-seek and retry, and unparseable incidents are logged and skipped.

## Monitoring

The platform self-observability runbook (Tier 2/Tier 3) covers broker and
consumer-group metrics (kafka-exporter/JMX), DLQ growth, error rate and
consumer-liveness alerts. For the current Compose stack the minimum checks are
`edap_consumer_lag`, `edap_aggregator_dead_letters_total`, and the aggregator's
processed/outcome counters.
