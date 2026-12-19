# Platform self-observability alert drills

_Generated 2026-12-19T12:02:05.336Z by `scripts/k6_platform_drill.py`; raw artifacts under `logs/k6/`._

## Rules loaded in Prometheus

Group `platform-self` from `/etc/prometheus/rules/prometheus-monitoring-kube-prometheus-prometheus-rulefiles-0/monitoring-platform-rules-1a354228-ac54-4a79-8eac-2312e6b08c2b.yaml` (interval 15s), last evaluation 2026-12-19T12:01:51.326981954Z, count=6.

| Rule | For | Health | State at start |
|---|---|---|---|
| PlatformGatewayWebhook5xx | 30 | ok | inactive |
| PlatformAggregatorDLQGrowth | 0 | ok | firing |
| PlatformAggregatorRetryErrors | 60 | ok | inactive |
| PlatformAggregatorStalled | 60 | ok | inactive |
| PlatformLagExporterDown | 60 | ok | inactive |
| PlatformAgentExecutorConsumerDown | 120 | ok | inactive |

## Alertmanager routing

- Platform alert names present in Alertmanager config: []
- Webhook matcher line(s): ['- alertname=~"KubePodPendingFault|KubePodCrashLoopFault|KubePodImagePullFault|KubePodOOMKilledFault|KubePVCPendingFault|KubeKafkaConsumerLagFault|KubeHTTP5xxFault|VLLMTTFTDegradation"']
- Route unchanged for platform alerts: True (Platform* alerts land on the `null` receiver; they fire in Prometheus and are visible in Alertmanager, but do not reach the gateway or create incidents).

## Drill 1 - PlatformAggregatorDLQGrowth (poison record -> dead_letter)

- Evidence reused from the live firing: Reused from the live dead_letter envelope: the poison was produced by the first drill attempt, whose post-produce polling hit a transient kafka-exporter read timeout before the script could write results. The alert fired from that real poison; no second poison was produced.
- Poison record: `event_id=platform-poison-20261219-120019`, key=`None`, raw_events partition/offset=`{"partition": 1, "offset": 10588}`, payload `{"schema_version": "1.0", "event_id": "platform-poison-20261219-120019", "source": "platform_drill", "type": "poison", "severity": "warning", "fingerprint": "platform-drill-20261219-120019"}` (valid JSON, missing `occurred_at`).
- Dead-letter envelope: `source_topic=raw_events` `consumer_group=aggregator` `attempts=0` `error='event missing required fields: [occurred_at]'` `failed_at=2026-12-19T12:00:20.288629422Z`; original payload preserved under `payload` (`event_id=platform-poison-20261219-120019`).
- Aggregator log lines: `["{\"time\":\"2026-12-19T12:00:20.288572206Z\",\"level\":\"WARN\",\"msg\":\"invalid event, dead-lettering\",\"service\":\"aggregator\",\"topic\":\"raw_events\",\"partition\":1,\"offset\":10588,\"error\":\"event missing required fields: [occurred_at]\"}", "{\"time\":\"2026-12-19T12:00:20.301118673Z\",\"level\":\"ERROR\",\"msg\":\"record moved to dead_letter\",\"service\":\"aggregator\",\"topic\":\"raw_events\",\"partition\":1,\"offset\":10588,\"attempts\":0,\"error\":\"event missing required fields: [occurred_at]\"}"]`
- Prometheus `increase(edap_aggregator_dead_letters_total[5m])` at capture: `1.0391578947368423`
- Alert fired: **True** (value=1.0340035087719297e+00, activeAt=2026-12-19T12:00:36.325473639Z)
- Alertmanager active at fire: `1`
- Resolved after the 5m increase window: **True**
- Alert state history: `[{"t": "2026-12-19T12:02:07.718Z", "elapsed_s": 0.1, "prom_state": "firing", "prom_value": "1.0340035087719297e+00", "prom_active_at": "2026-12-19T12:00:36.325473639Z", "am_active": 1}]`

## Drill 2 - PlatformLagExporterDown (stop/start only the host lag-exporter)

- Container before: `edap-lag-exporter-1 Up 3 hours`; during: `edap-lag-exporter-1 Exited (0) About a minute ago`; after: `edap-lag-exporter-1 Up 15 seconds`
- `up` host target before/while down/after: `1.0` / `0.0` / `1.0`
- Kind lag-exporter target (unaffected) while down: `1.0`
- Alert fired: **True** (value=0e+00)
- Alertmanager active at fire: `1`
- Resolved: **True** (Alertmanager active=0)
- Alert state history: `[{"t": "2026-12-19T12:05:27.032Z", "elapsed_s": 0.1, "prom_state": "none", "prom_value": null, "prom_active_at": null, "am_active": 0}, {"t": "2026-12-19T12:05:37.163Z", "elapsed_s": 10.2, "prom_state": "pending", "prom_value": "0e+00", "prom_active_at": "2026-12-19T12:05:36.325473639Z", "am_active": 0}, {"t": "2026-12-19T12:06:38.133Z", "elapsed_s": 71.2, "prom_state": "firing", "prom_value": "0e+00", "prom_active_at": "2026-12-19T12:05:36.325473639Z", "am_active": 1}]`
- Resolve history: `[{"t": "2026-12-19T12:06:48.821Z", "elapsed_s": 0.1, "prom_state": "firing", "prom_value": "0e+00", "prom_active_at": "2026-12-19T12:05:36.325473639Z", "am_active": 1}, {"t": "2026-12-19T12:06:53.859Z", "elapsed_s": 5.1, "prom_state": "none", "prom_value": null, "prom_active_at": null, "am_active": 0}]`

## Gaps / notes

- PlatformGatewayWebhook5xx, PlatformAggregatorRetryErrors, PlatformAggregatorStalled and PlatformAgentExecutorConsumerDown are loaded health=ok and were not triggered live: triggering them requires a Kafka produce failure, a Redis/dependency failure, stopping the host aggregator, or scaling down the live agent/executor. Each is documented in its runbook.
- The DLQ drill evidence was captured in reuse mode: the first attempt produced the poison and the aggregator dead-lettered it and fired the alert, but the script's post-produce kafka-exporter poll hit a transient read timeout before it could write results. The script now retries kafka-exporter reads; no second poison was produced, and the firing/resolution evidence below comes from that real poison.
- Platform* alerts route to Alertmanager's `null` receiver by design (webhook matcher unchanged); they appear in Prometheus and Alertmanager but do not create incidents.
- The DLQ poison record and dead-letter envelope are intentionally left in Kafka for traceability; they are not removed. Replaying the DLQ record would re-ingest the (still invalid) payload, so it needs a corrected payload or a different replay design.

## Reproduction

```powershell
I:\DATA\学习\个人项目\event-driven-agent\.venv\Scripts\python.exe scripts\k6_platform_drill.py --mode all --reuse-dlq --resolve
```
