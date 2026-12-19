# Live paging drill — Platform*/Kafka*/SLO alerts -> local alert sink

_Generated 2026-12-19T14:45:32Z by `scripts/paging_drill.py --mode all`; drill directory `logs\paging\drills\20261219-144532`; sink file `logs\paging\alerts.jsonl`._

## Route and sink state

- Alertmanager paging matcher `Platform.*|Kafka.*|SLO.*` present: **True**; receiver `paging` present: **True**
- Fault matcher (8 *Fault names -> `webhook`) present: **True**; receivers: `['null', 'webhook', 'paging']`
- Sink before/after: received `0` -> `6` notifications; JSONL `logs\paging\alerts.jsonl`

## Fault chain (verified live after the paging route was applied)

- Route applied at `2026-12-19T14:39:32Z` (from `eval/results/slo-paging-route.json`).
- Prometheus *Fault alerts at drill start: `['KubePVCPendingFault']`
- Alertmanager *Fault alerts -> receivers: `[('KubePVCPendingFault', ['webhook'])]`
- Gateway `raw event accepted` lines since the route change: **13** (`['crashloop_backoff', 'image_pull_backoff', 'oom_killed', 'pod_pending', 'pvc_pending']`)

## Drill 1 — DLQ poison burst -> PlatformAggregatorDLQGrowth + SLOAggregatorSettleHealthFastBurn

- Baseline: settled 1h = `27.113`, settled 5m = `11.579`, dead_letter offset `1.0`; chose **4** poison record(s) so the 1h settle-error ratio is ~12.9% (expected burn 25.71x > 14.4x).
- Poison: 4 records (valid JSON, missing `occurred_at`), event ids `['platform-poison-20261219-144532-1', 'platform-poison-20261219-144532-2', 'platform-poison-20261219-144532-3', 'platform-poison-20261219-144532-4']`, producer exit `0`; dead_letter offset `1.0` -> `5.0`; `increase(edap_aggregator_dead_letters_total[5m])` = `4.010498245614035`.
- Aggregator log lines: `["{\"time\":\"2026-12-19T14:45:35.724640991Z\",\"level\":\"WARN\",\"msg\":\"invalid event, dead-lettering\",\"service\":\"aggregator\",\"topic\":\"raw_events\",\"partition\":0,\"offset\":9382,\"error\":\"event missing required fields: [occurred_at]\"}", "{\"time\":\"2026-12-19T14:45:35.74051577Z\",\"level\":\"ERROR\",\"msg\":\"record moved to dead_letter\",\"service\":\"aggregator\",\"topic\":\"raw_events\",\"partition\":0,\"offset\":9382,\"attempts\":0,\"error\":\"event missing required fields: [occurred_at]\"}", "{\"time\":\"2026-12-19T14:45:35.741013262Z\",\"level\":\"WARN\",\"msg\":\"invalid event, dead-lettering\",\"service\":\"aggregator\",\"topic\":\"raw_events\",\"partition\":2,\"offset\":9353,\"error\":\"event missing required fields: [occurred_at]\"}", "{\"time\":\"2026-12-19T14:45:35.752201452Z\",\"level\":\"ERROR\",\"msg\":\"record moved to dead_letter\",\"service\":\"aggregator\",\"topic\":\"raw_events\",\"partition\":2,\"offset\":9353,\"attempts\":0,\"error\":\"event missing required fields: [occurred_at]\"}"]`
- Dead-letter residue: 4 poison record(s) appended to the dead_letter topic (offset 1 -> 5.0); left for traceability/replay, no incident/action created.
- **PlatformAggregatorDLQGrowth**: Prometheus firing = **True** after `9.1s`; Alertmanager receivers = `[['paging']]`; sink receipt = **True** after `0.0s`.
  - receipt: `received_at=2026-12-19T14:45:51.334Z`, `receiver=paging`, `status=firing`, alerts `[('PlatformAggregatorDLQGrowth', 'firing')]`
- **SLOAggregatorSettleHealthFastBurn** (real burn from the poison burst): Prometheus firing = **True** after `130.5s`; burn_1h = `25.805983349417616`, burn_5m = `66.65555462955248`, ratio_1h = `0.8709700832529119`, ratio_5m = `0.6667222268522376`; Alertmanager receivers = `[['paging']]`; sink receipt = **True** after `0.0s`.
  - receipt: `received_at=2026-12-19T14:47:59.682Z`, `receiver=paging`, `status=firing`, alerts `[('SLOAggregatorSettleHealthFastBurn', 'firing', 'aggregator-settle-health', 'fast')]`
- Gateway isolation: accepted `47.0` -> `48.0` (delta `1.0`; any delta is concurrent real *Fault traffic since the drill start, not these alerts; *Fault events logged in the phase window: `[]`); Platform*/SLO/poison lines in gateway logs = **0**.

## Drill 2 — KafkaExporterDown (stop/start only the host kafka-exporter) -> Kafka* page

- Container before: `edap-kafka-exporter Up 4 hours`; `up{job="kafka-exporter"}` before = `1.0`; stop exit `0`.
- While down: `up=0` reached = `True` after `6.1s`; Prometheus firing = **True** after `73.0s`; Alertmanager receivers = `[['paging']]`; sink receipt = **True** after `0.0s`.
  - receipt: `received_at=2026-12-19T14:49:22.000Z`, `receiver=paging`, `status=firing`, alerts `[('KafkaExporterDown', 'firing')]`
- Gateway isolation: accepted `48.0` -> `48.0`; KafkaExporterDown lines in gateway logs = **0**.
- Restart exit `0`; `up=1` again = `True` after `15.3s`; Prometheus alert inactive = `True` after `12.2s`; container after: `edap-kafka-exporter Up 28 seconds`.

## Resolution

- Waited `73.7s`; resolved sink receipts: `['KafkaExporterDown', 'PlatformAggregatorDLQGrowth', 'SLOAggregatorSettleHealthFastBurn']`; all_resolved = **True**.
- Last state history entry: `{"t": "2026-12-19T14:50:49Z", "elapsed_s": 57.4, "am_active": {"PlatformAggregatorDLQGrowth": 0, "SLOAggregatorSettleHealthFastBurn": 0, "KafkaExporterDown": 0}, "prom": {"PlatformAggregatorDLQGrowth": "none", "SLOAggregatorSettleHealthFastBurn": "none", "KafkaExporterDown": "none"}, "prom_slo": "none", "resolved_receipts": ["KafkaExporterDown"]}`
- All resolved receipts arrived within ~10-30s of Prometheus marking the alerts inactive: Prometheus sends resolved alerts to Alertmanager, which forwards them because the paging receiver has send_resolved: true. The global resolve_timeout: 5m only applies if an alert disappears without a resolved notification.

## Sink receipts (all notifications)

- `2026-12-19T14:45:51.334Z` receiver=`paging` status=`firing` alerts=`[('PlatformAggregatorDLQGrowth', 'firing')]`
- `2026-12-19T14:47:59.682Z` receiver=`paging` status=`firing` alerts=`[('SLOAggregatorSettleHealthFastBurn', 'firing')]`
- `2026-12-19T14:49:22.000Z` receiver=`paging` status=`firing` alerts=`[('KafkaExporterDown', 'firing')]`
- `2026-12-19T14:50:22.012Z` receiver=`paging` status=`resolved` alerts=`[('KafkaExporterDown', 'resolved')]`
- `2026-12-19T14:50:51.341Z` receiver=`paging` status=`resolved` alerts=`[('PlatformAggregatorDLQGrowth', 'resolved')]`
- `2026-12-19T14:50:59.681Z` receiver=`paging` status=`resolved` alerts=`[('SLOAggregatorSettleHealthFastBurn', 'resolved')]`

## Notes

- The DLQ poison records are left in the `dead_letter` topic for traceability; they are not replayed. No incident or action is created by them (`incidents`/`actions` untouched by this drill); the only gateway traffic during the drill is concurrent real *Fault alerts if any, listed under fault-chain/gateway isolation.
- The paging sink is a local stand-in for a real on-call integration: `scripts/alert_sink.py` on `0.0.0.0:19095` -> `logs/paging/alerts.jsonl`; swap the `paging` receiver URL for PagerDuty/Slack to page a human.
- Problems: `none`
