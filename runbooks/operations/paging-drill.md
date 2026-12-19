# Paging drill — Platform*/Kafka*/SLO alerts → local sink

Reproducible procedure for the P1 paging proof. It runs two bounded,
reversible drills and records the evidence in
`eval/results/slo-paging-drill.{json,md}` + `logs/paging/drills/<ts>/`:

1. **DLQ poison burst** → `PlatformAggregatorDLQGrowth` (for 0s) and, when the
   settle-error ratio crosses the fast-burn threshold,
   `SLOAggregatorSettleHealthFastBurn` (real Prometheus rule; 2m hold).
2. **`KafkaExporterDown`** → stop only the host `edap-kafka-exporter` for ~80s,
   then start it again (Kafka* page; `KafkaExporterDown` fires after 1m).

It also waits for the **resolved** notifications and captures the live
fault-chain evidence (real `*Fault` alerts on the `webhook` receiver and
gateway acceptances after the paging route was applied).

## Prerequisites

- kind `aiops` + Compose stack running; Prometheus and Alertmanager
  port-forwards on `127.0.0.1:19090` / `19093` (Grafana 19090 — see
  `docs/grafana.md` for the port-forward commands).
- `edap-kafka-exporter` container up (`up{job="kafka-exporter"} == 1`).
- Paging route applied and verified (`python scripts/paging_apply_route.py
  --dry-run` reports the route present, or see `eval/results/slo-paging-route.json`).
- Sink running on `0.0.0.0:19095` and reachable from the Alertmanager pod:
  ```powershell
  $env:NO_PROXY='127.0.0.1,localhost'
  .venv\Scripts\python.exe scripts\alert_sink.py   # or the detached Start-Process in paging.md
  curl.exe -s http://127.0.0.1:19095/health
  ```
- Platform + SLO + Tier 3 rules loaded (`health=ok`); the drill checks this.
- The drill script is safe to re-run; it computes the poison count from the
  current 1h/5m settled counts and caps it (`--max-poisons`, default 6). Every
  run leaves that many extra records in the `dead_letter` topic (offset grows);
  they are traceable and not replayed.

## Run

```powershell
$env:NO_PROXY='127.0.0.1,19090,19093,19095,13000,localhost'
.venv\Scripts\python.exe scripts\paging_drill.py --mode all --wait-resolved `
  --out eval\results\slo-paging-drill.json
```

Runtime: about 6–8 minutes with `--wait-resolved` (poison burst → Platform fire
~10s → SLO burn fire ~2m → KafkaExporterDown ~1m → restart → resolved
notifications). Without `--wait-resolved` it finishes after the KafkaExporterDown
restart (~4–5 min). `--mode dlq` or `--mode kafka-exporter-down` run one half.

How the poison count is chosen: with `S1h` settled records in the last hour,
`N = ceil(0.11 / 0.89 * S1h)` (at least 2, at most `--max-poisons`), so the
expected 1h settle-error ratio is ~11% — above the 7.2% fast-burn threshold for
a 99.5% SLO — and the 5m ratio is also above 11%. The actual N is recorded in
`phases.dlq.baseline.chosen_poisons` with the expected ratio/burn. If live
settled traffic surges during the 2m hold, the 1h ratio can be diluted below
7.2% and the SLO alert may not fire; the script reports that honestly (Platform
page still delivered). At the 14:45 UTC run the baseline was 1h=27.1, 5m=11.6,
so N=4 (expected 1h error 12.9%, burn 25.7x).

## What to watch / verify manually

```powershell
# Prometheus alert states (firing/pending)
curl.exe -s http://127.0.0.1:19090/api/v1/alerts
# Alertmanager active + receivers
curl.exe -s "http://127.0.0.1:19093/api/v2/alerts?active=true"
# sink receipts (one JSON object per line; /alerts?limit=N for the API)
curl.exe -s "http://127.0.0.1:19095/alerts?limit=5"
Get-Content logs\paging\alerts.jsonl -Tail 8
# dead-letter topic: Prometheus offset (should increase by N), and the poison
# log lines in Loki:
#   {job="edap-docker", service="aggregator"} |~ "dead-lettering|record moved to dead_letter"
#   {job="edap-docker", service="aggregator"} |= "platform-poison-"
# kafka-exporter during the Kafka drill
curl.exe -s http://127.0.0.1:19090/api/v1/query --data-urlencode 'query=up{job="kafka-exporter"}'
docker ps --filter name=edap-kafka-exporter
```

Do not edit the Alertmanager config or rule thresholds during the drill. To
check routing without sending anything, run `amtool` in the Alertmanager pod
against the live config (the pod root fs is read-only; the live rendered config
is `/etc/alertmanager/config_out/alertmanager.env.yaml`):

```powershell
kubectl -n monitoring exec alertmanager-monitoring-kube-prometheus-alertmanager-0 -c alertmanager -- `
  sh -c 'amtool config routes test --config.file=/etc/alertmanager/config_out/alertmanager.env.yaml alertname=PlatformAggregatorDLQGrowth'
# -> paging
```

## Observed result — 2026-12-19 14:45–14:51 UTC

Baseline at drill start: settled 1h = 27.113, 5m = 11.579, dead_letter offset 1;
4 poison records produced (`platform-poison-20261219-144532-1..4`, valid JSON
missing `occurred_at`); aggregator logged `invalid event, dead-lettering` +
`record moved to dead_letter` (attempts=0) for partitions 0/2; dead_letter
offset 1 → 5.

| Page | Prometheus firing | sink firing receipt (`receiver=paging`) | resolved receipt |
|---|---|---|---|
| `PlatformAggregatorDLQGrowth` | 9.1s after produce | `2026-12-19T14:45:51.334Z` | `2026-12-19T14:50:51.341Z` |
| `SLOAggregatorSettleHealthFastBurn` (`slo_id=aggregator-settle-health`, `slo_burn=fast`, `critical`) | 130.5s; at fire `burn_1h=25.81x`, `burn_5m=66.66x`, `ratio_1h=87.1%`, `ratio_5m=66.7%` | `2026-12-19T14:47:59.682Z` | `2026-12-19T14:50:59.681Z` |
| `KafkaExporterDown` | 73.0s after stop; `up=0` reached in 6.1s | `2026-12-19T14:49:22.000Z` | `2026-12-19T14:50:22.012Z` |

- kafka-exporter: stop exit 0; `up=1` again 15.3s after start; Prometheus alert
  inactive 12.2s later; container `edap-kafka-exporter Up 28 seconds`; broker
  count back to 1.
- Gateway isolation: DLQ phase gateway accepted `47 → 48` (one concurrent real
  *Fault event; fault types in the window: `pod_pending`, `pvc_pending`,
  `image_pull_backoff`, `crashloop_backoff`, `oom_killed`); Kafka phase
  `48 → 48`. **0** Platform*/SLO*/poison/KafkaExporterDown lines in the gateway
  logs.
- Fault chain: `KubePVCPendingFault` was active on the Alertmanager `webhook`
  receiver at drill start; 13 real `*Fault` events were accepted by the gateway
  after the paging route was applied (14:39:32 UTC) — the fault route keeps
  working.
- Resolution: wait 73.7s; all three resolved receipts captured;
  `all_resolved=true`. Prometheus alerts were inactive by 14:50:41–14:50:49.
- Result: `ok=true`, `problems=[]`.

## Interpreting the evidence

- `eval/results/slo-paging-drill.json` is the machine-readable record;
  `eval/results/slo-paging-drill.md` is the rendered summary. Sections:
  `route`, `fault_chain`, `phases.dlq` (baseline, poison, after_consume,
  aggregator_log_lines, dlq_alert, slo_alert, gateway_isolation),
  `phases.kafka_exporter_down` (before, stop, target_down, alert, gateway
  isolation, start, target_back, prometheus_inactive, after), `resolution`,
  `sink.receipts`, `problems`, `ok`.
- Sink receipts are also in `logs/paging/alerts.jsonl`; the raw Alertmanager
  payloads (labels, annotations, startsAt/endsAt) are in `sink.receipts` in the
  evidence and in `/alerts`.
- Loki evidence for the DLQ lines is `eval/results/slo-logs-verify.json`
  (`aggregator-deadletter` query, re-run after the drill).

## Cleanup / re-run

- The poison records stay in `dead_letter` for traceability (the script does not
  replay them). Dead-letter offset after the 14:45 run: 5. Replay only corrected
  payloads (`cmd/dlq-replay`); the raw envelopes are invalid on purpose.
- `edap-kafka-exporter` is restarted by the script; verify
  `kafka_brokers == 1` and `up{job="kafka-exporter"} == 1` after a run.
- The sink is left running; stop it with the PID in `logs/paging/alert_sink.pid`
  if you no longer want pages recorded.
- To re-run: just run the command again; each run adds another `N` poison
  records (and takes ~6–8 min with `--wait-resolved`). Use `--mode dlq` or
  `--mode kafka-exporter-down` to limit scope. Do not run it repeatedly for
  demonstration — the dead-letter topic is a human-drained queue.

## Related

- `runbooks/operations/paging.md` — route/sink operations, response steps.
- `runbooks/operations/slo-runbook.md` — per-SLO diagnosis.
- `docs/slo.md` — objectives, measurement, what is NOT measured.
- `scripts/paging_drill.py`, `scripts/paging_apply_route.py`, `scripts/alert_sink.py`.
