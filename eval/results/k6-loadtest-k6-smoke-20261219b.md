# k6 gateway load test - k6-smoke-20261219b

_Generated 2026-12-19T11:49:59.698Z by `scripts/k6_loadtest.py`; raw evidence under `logs/k6/k6-smoke-20261219b/`._

## Parameters

| Metric | Value |
|---|---|
| Gateway | http://127.0.0.1:18000/webhook |
| k6 | k6.exe v1.8.3 (go1.27.5, windows/amd64) |
| k6 install | go install go.k6.io/k6@latest (go1.27.5, GOPATH/GOCACHE/GOBIN under logs/k6, GOPROXY=https://goproxy.cn,https://proxy.golang.org,direct) |
| Run fingerprint prefix | `run=k6-smoke-20261219b` |
| Fingerprints / alert types | 1 |
| Unique events | 3 (3 per fingerprint) |
| Intentional duplicate redeliveries | 1 |
| Total events offered / requests | 4 / 4 |
| Offered rate / duration | 1 req/s for 4s |
| Aggregation window applied to startsAt | 2026-12-19T11:45:00Z |
| k6 exit code | 0 |

## Headline metrics

| Metric | Value |
|---|---|
| Offered events | 4.0 |
| Sent events (HTTP response received) | 4.0 |
| Gateway 2xx responses | 4.0 |
| Gateway 503 responses | 0.0 |
| Gateway 4xx / other / network errors | 0.0 / 0.0 / 0.0 |
| Gateway-accepted events (202 body `accepted` sum) | 4.0 |
| Gateway-rejected events (sent - accepted) | 0.0 |
| Achieved request rate (k6 `http_reqs.rate`) | 0.9997229018046924 req/s |
| Offered events / actual run duration | 1.0 events/s over 4.001s |
| Request latency p50 / p95 / p99 (k6 summary) | 13.95475 / 34.623954999999995 / 37.502071 ms |
| Request latency p50 / p95 / p99 (recomputed from raw JSON) | 13.955 / 34.624 / 37.502 ms |
| HTTP req duration avg / max | 19.80065 / 38.2216 ms |
| Custom webhook_latency_ms p50 / p95 / p99 | 16.5 / 36.7 / 39.34 ms |
| k6 http_req_failed rate | 0 |
| k6 dropped_iterations | 0.0 |

## Kafka raw_events and lost-event reconciliation

| Metric | Value |
|---|---|
| raw_events offsets before (p0/p1/p2) | {'0': 9175.0, '1': 10537.0, '2': 9291.0} |
| raw_events offsets after (p0/p1/p2) | {'0': 9175.0, '1': 10537.0, '2': 9295.0} |
| raw_events growth (all producers) | 4.0 |
| raw_events records from this run (fingerprint `run=...`) | 4 |
| raw_events records from other producers | 0.0 |
| raw_events distinct event_ids from this run | 3 |
| raw_events intentional-redelivery records from this run | 1 |
| Gateway events_produced delta (all gateway traffic) | 4.0 |
| Gateway multi-alert? (1 alert/request) | yes - 1 firing alert per webhook |
| Lost events (`accepted - raw_events_from_this_run`) | 0.0 |
| Lost-event formula requested (`offered - raw_events_unique - duplicate_outcomes`) | 0.0 |
| Duplicate outcomes attributed to this run | 1 |
| Literal `offered - raw_events_growth - duplicate_outcomes` | -1.0 |

Method: the new raw_events offset range (baseline -> post-drain) was consumed with `kafka-console-consumer.sh --partition --offset --max-messages` and each record was attributed by `run=<RUN_ID>` in its fingerprint. Kafka growth = sum of `kafka_topic_partition_current_offset`. Aggregator outcomes are attributed directly: window keys (`edap:window:<fingerprint>:<window_start>`) give the number of incidents/processed events, `edap:processed:<event_id>` EXISTS confirms every unique event_id was handled, and the deterministic schedule gives `duplicate = records - distinct event_ids`, `suppressed = distinct event_ids - processed`. `lost = accepted - raw_events_from_this_run` (0 = every event accepted by the gateway is in raw_events). The requested formula is reported as `offered - raw_events_unique - duplicate_outcomes` = 0 (raw_events_unique = distinct event_ids from this run). The literal reading `offered - raw_events_growth - duplicate_outcomes` is negative by the number of intentional redeliveries because duplicates are intentionally persisted in raw_events and only deduplicated by the aggregator; it is not a loss.

## Aggregator (host Compose aggregator, group `aggregator`, metrics :9102)

| Metric | Value |
|---|---|
| processed outcomes: attributed to run / all metrics delta | 1 / 1.0 |
| suppressed outcomes: attributed to run / all metrics delta | 2 / 2.0 |
| duplicate outcomes: attributed to run / all metrics delta | 1 / 1.0 |
| outcomes total: attributed to run / all metrics delta | 4 / 4.0 |
| incidents produced: attributed to run / all metrics delta | 1 / 1.0 |
| dead letters / retries / lag-poll errors (deltas) | 0.0 / 0.0 / 0.0 |
| outcomes from other producers (delta - attributed) | processed=0.0, suppressed=0.0, duplicate=0.0 |
| Redis window keys found (of expected) | 1 / 1 |
| Redis processed event_ids found (of expected) | 3 / 3 |
| Attribution method | Redis window keys -> processed/incidents; Kafka raw range -> distinct event_ids, redelivery records, suppressed; aggregator log -> incident ids. Independent of concurrent external traffic. |

Incidents attributed to this run (deterministic on fingerprint + 5-minute window):

| Type | Incident ID | Action ID | Fingerprint |
|---|---|---|---|
| pod_pending | `6f91feb8-2fad-5873-96f8-ca76f4edb913` | `2b1e1133-c73f-5cdc-bf26-073a4f12381a` | `alertname=KubePodPendingFault;namespace=faults;pod=k6-load-k6-smoke-20261219b-0;run=k6-smoke-20261219b;severity=warning` |

## Consumer lag

| Metric | Value |
|---|---|
| aggregator lag before / peak / final | 0.0 / 0.0 / 0.0 |
| aggregator-k8s (kind) lag before / peak / final | 8.0 / 12.0 / 12.0 |
| agent-k8s lag before / peak / final | 0.0 / 1.0 / 0.0 |
| executor lag before / peak / final | 0.0 / 0.0 / 0.0 |
| kind aggregator peak replicas | 0 |
| aggregator drain time | 0.13s (settled=True) |
| agent/executor settle time | 14.75s (settled=True) |

## Downstream: incidents -> agent -> actions -> executor

| Metric | Value |
|---|---|
| Expected actions for this run (one per incident) | 1 |
| Our actions found in Postgres (`executor_actions`) | 1 |
| Our actions states | {"pending_approval": 1} |
| Our duplicate_delivery audit rows | 0 |
| Our duplicate action rate (dup rows / (actions + dup rows)) | 0.0 |
| Executor duplicates_total delta (all traffic) | 0.0 |
| Executor actions_total{proposed} delta (all traffic) | 1.0 |
| Executor global duplicate rate (delta) | 0.0 |
| Actions/duplicates created since run start (Postgres, all traffic) | {"actions_created_since_run_start": 1, "duplicate_audit_rows_since_run_start": 0} |
| Actions observed in agent consumer log for our incidents | 0 |

## Warnings / gaps

- None.

## Side effects and cleanup

Bounded synthetic load: 4 records in raw_events, 1 new incidents with run fingerprint `run=k6-smoke-20261219b`, up to 1 actions pending approval in Postgres, 0 duplicate action deliveries for this run. No service was restarted; no eval result files were modified. Synthetic records are left in Kafka/Redis/Postgres with fingerprint/run label `k6-smoke-20261219b` for traceability; they are not part of the 192-task evaluation dataset.

## Artifacts

- baseline_snapshot: `I:\DATA\学习\个人项目\event-driven-agent\logs\k6\k6-smoke-20261219b\snapshot-before.json`
- k6_stdout: `I:\DATA\学习\个人项目\event-driven-agent\logs\k6\k6-smoke-20261219b\k6-stdout.log`
- k6_stderr: `I:\DATA\学习\个人项目\event-driven-agent\logs\k6\k6-smoke-20261219b\k6-stderr.log`
- k6_summary: `I:\DATA\学习\个人项目\event-driven-agent\logs\k6\k6-smoke-20261219b\k6-summary.json`
- k6_raw: `I:\DATA\学习\个人项目\event-driven-agent\logs\k6\k6-smoke-20261219b\k6-raw.json`
- after_aggregator_snapshot: `I:\DATA\学习\个人项目\event-driven-agent\logs\k6\k6-smoke-20261219b\snapshot-after-aggregator.json`
- raw_range: `I:\DATA\学习\个人项目\event-driven-agent\logs\k6\k6-smoke-20261219b\raw-range-attribution.json`
- aggregator_run_log: `I:\DATA\学习\个人项目\event-driven-agent\logs\k6\k6-smoke-20261219b\aggregator-run.log`
- agent_consumer_run_log: `I:\DATA\学习\个人项目\event-driven-agent\logs\k6\k6-smoke-20261219b\agent-consumer-run.log`
- after_pipeline_snapshot: `I:\DATA\学习\个人项目\event-driven-agent\logs\k6\k6-smoke-20261219b\snapshot-after-pipeline.json`
- lag_samples: `I:\DATA\学习\个人项目\event-driven-agent\logs\k6\k6-smoke-20261219b\lag-samples.json`
- results_json: `I:\DATA\学习\个人项目\event-driven-agent\eval\results\k6-loadtest-k6-smoke-20261219b.json`
- results_md: `I:\DATA\学习\个人项目\event-driven-agent\eval\results\k6-loadtest-k6-smoke-20261219b.md`

## Reproduction

```powershell
I:\DATA\学习\个人项目\event-driven-agent\.venv\Scripts\python.exe scripts\k6_loadtest.py --run-id k6-smoke-20261219b --fingerprints 1 --events-per-fingerprint 3 --duplicates 1 --duration 4 --rate 1 --pipeline-timeout 90
```
