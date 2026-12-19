# Paging — Alertmanager route, local alert sink and response steps

Companion to `docs/slo.md` (objectives/measurement), `docs/platform-observability.md`
(platform rules), `docs/tier3.md` (Kafka rules) and
`runbooks/operations/slo-runbook.md` (per-SLO diagnosis).

## What changed

Before P1 the Alertmanager route matched only the eight `*Fault` alert names
(`webhook` → gateway `:18000`) and everything else landed on `null`. Platform*,
Kafka* and SLO* alerts fired in Prometheus and showed in Alertmanager, but
nobody was paged. P1 adds:

- a **`paging` receiver** — webhook `http://host.docker.internal:19095/webhook`,
  `send_resolved: true`;
- a **second route** after the unchanged fault route:
  `alertname=~"Platform.*|Kafka.*|SLO.*"` → `paging`;
- a **local sink** — `scripts/alert_sink.py`, bound on `0.0.0.0:19095`, storing
  every notification in `logs/paging/alerts.jsonl` and serving `/health` and
  `/alerts`;
- the same route/receiver in `deploy/helm/kube-prometheus-stack-values.yaml`.

The `null` fallback is unchanged: anything that matches neither route (e.g.
`TargetDown`, `Watchdog`, `CPUThrottlingHigh`, cluster infra alerts) still goes
to `null`.

| Alert family | Receiver | Destination | Creates EDAP incident? |
|---|---|---|---|
| `KubePodPendingFault`, `KubePodCrashLoopFault`, `KubePodImagePullFault`, `KubePodOOMKilledFault`, `KubePVCPendingFault`, `KubeKafkaConsumerLagFault`, `KubeHTTP5xxFault`, `VLLMTTFTDegradation` | `webhook` (unchanged, first route) | gateway `http://host.docker.internal:18000/webhook` | **yes** (existing fault chain) |
| `Platform*` (6 alerts), `Kafka*` (5 Tier 3 alerts), `SLO*` (12 burn alerts) | `paging` (new, second route) | local sink `http://host.docker.internal:19095/webhook` | **no** (by design) |
| everything else | `null` (root) | dropped | no |

The two regexes are disjoint: `*Fault` names start with `Kube` or `VLLM`; the
paging regex only matches names starting with `Platform`/`Kafka`/`SLO`.
`KubeKafkaConsumerLagFault` is a `Kube*Fault` and stays on the gateway; the
Tier 3 `Kafka*` names (`KafkaExporterDown`, `KafkaBrokerNoActiveBrokers`,
`KafkaUnderReplicatedPartitions`, `KafkaTopicPartitionOffline`,
`KafkaConsumerGroupLagHigh`) page the sink.

## Where the config lives and how it is applied

Alertmanager is managed by the Prometheus Operator, installed by the
kube-prometheus-stack Helm release `monitoring`. The chart renders
`alertmanager.config` into the secret
`monitoring/alertmanager-monitoring-kube-prometheus-alertmanager`
(key `alertmanager.yaml`; the config-reloader sidecar gzips it to
`/etc/alertmanager/config/alertmanager.yaml.gz` and renders the live
`/etc/alertmanager/config_out/alertmanager.env.yaml`).

The Helm chart repository is not configured on this machine, so the live
change was applied by patching that secret **and** updating the values file
(so the next `helm upgrade` reproduces it):

- `deploy/helm/kube-prometheus-stack-values.yaml` — `alertmanager.config.route`
  gained the paging route after the unchanged fault route;
  `alertmanager.config.receivers` gained `paging`. The diff to the rendered
  live config is exactly two inserted blocks (`logs/paging/route.diff`).
- `logs/paging/backup/` — pre-change backups:
  `alertmanager-secret.before.json`, `alertmanager-config.before.yaml`,
  `alertmanager-config.before.sha256`,
  `kube-prometheus-stack-values.yaml.bak`, plus the proposed config and patch.
- `scripts/paging_apply_route.py` does the safe apply:
  1. read the live secret + back it up;
  2. build the new config by inserting only the two blocks (refuses to touch
     the secret if the fault route/receiver patterns are not found);
  3. validate with `amtool check-config` and test 35 alert-name routes
     (`*Fault` → `webhook`, `Platform*`/`Kafka*`/`SLO*` → `paging`, others →
     `null`) by piping the proposed config to the Alertmanager pod's
     `/dev/stdin` **before** patching;
  4. patch the secret and wait for the Alertmanager reload;
  5. re-run `check-config` + the 35 route tests against the live config, check
     the fault matcher, the paging URL and the values-file alignment;
  6. **auto-rollback** from the backup if any post-apply check fails.

Apply/dry-run/rollback (evidence: `eval/results/slo-paging-route.json`):

```powershell
$env:NO_PROXY='127.0.0.1,19093,19090,localhost'
python scripts/paging_apply_route.py --dry-run    # backup + diff + validate only
python scripts/paging_apply_route.py              # apply + verify (idempotent if already applied)
python scripts/paging_apply_route.py --rollback   # restore the backup and verify
```

Verified on 2026-12-19: dry-run 35/35; apply reloaded Alertmanager in **61.3s**;
live `amtool` check-config ok; **35/35 live route tests** ok; fault-chain
routes unchanged; values file aligned. The route evidence records the config
hashes, diff, backup paths and every route test result.

> If you edit the values file and later run `helm upgrade`, the chart will
> regenerate the secret from values (the same two blocks plus the chart's
> default inhibit rules/templates, which the direct patch preserved). Verify
> with `python scripts/paging_apply_route.py --dry-run` afterwards — it will
> report "already present; no change" when aligned.

## Alert sink operations

`scripts/alert_sink.py` (stdlib only) listens on `0.0.0.0:19095` and appends one
JSON line per Alertmanager notification to `logs/paging/alerts.jsonl`. Each line
contains `received_at`, `receiver`, `status`, `groupKey`, `groupLabels`,
`commonLabels`, `commonAnnotations`, `alerts[]` (status, alertname, labels,
annotations, startsAt/endsAt, generatorURL, fingerprint) and the full `raw`
payload. Resolved notifications are stored too (`send_resolved: true`).

```powershell
# foreground
.venv\Scripts\python.exe scripts\alert_sink.py
# detached (as left running for the P1 drill; PID in logs/paging/alert_sink.pid)
$p = Start-Process -FilePath (Resolve-Path .venv\Scripts\python.exe) `
  -ArgumentList 'scripts\alert_sink.py' -WindowStyle Hidden `
  -RedirectStandardOutput logs\paging\sink.out.log `
  -RedirectStandardError logs\paging\sink.err.log -PassThru
Set-Content logs\paging\alert_sink.pid $p.Id

curl.exe -s http://127.0.0.1:19095/health          # {"status":"ok","received":N,"last":[...]}
curl.exe -s "http://127.0.0.1:19095/alerts?limit=5" # last notifications as JSON
Get-Content logs\paging\alerts.jsonl -Tail 3        # raw stored lines
# stop
Stop-Process -Id (Get-Content logs\paging\alert_sink.pid)
```

The sink is a **local dev stand-in** for a real on-call integration: there is no
ack, no escalation, no PagerDuty/Slack. To page a human, change the `paging`
receiver's `url` in the values file (and the live config) to the real webhook;
the route matchers stay the same.

Check the sink from the Alertmanager pod's network, if delivery fails:

```powershell
kubectl -n monitoring exec alertmanager-monitoring-kube-prometheus-alertmanager-0 -c alertmanager -- \
  wget -qO- --timeout=5 http://host.docker.internal:19095/health
# (if wget is unavailable, check the pod logs and the sink log instead)
kubectl -n monitoring logs alertmanager-monitoring-kube-prometheus-alertmanager-0 -c alertmanager --tail=50 | Select-String -Pattern 'paging|webhook|error|Notify'
```

If the Alertmanager pod cannot resolve `host.docker.internal` (it can on this
Docker Desktop setup — the gateway webhook has used it since Tier 1), the sink
URL needs the host IP or an `extraHosts` entry on the Alertmanager spec; that is
the same troubleshooting as the gateway webhook in the README.

## Response steps (when a page arrives)

The page is a receipt in `logs/paging/alerts.jsonl` (and `/alerts?limit=N`).
Alertmanager sends **firing** when the alert fires and a **resolved**
notification shortly after Prometheus marks the alert inactive (in the live
drill: 10–30s after Prometheus inactivity; Prometheus sends resolved alerts to
Alertmanager, so the global `resolve_timeout: 5m` does not delay them — it only
applies if an alert disappears without a resolved notification).
`Platform*`/`Kafka*`/`SLO*` pages do not create EDAP incidents and do not go to
the gateway.

1. **Read the receipt.** Note `received_at`, `receiver` (`paging`), `status`
   (`firing`/`resolved`), and per alert: `alertname`, `slo_id`, `slo_burn`,
   `severity`, `startsAt`, `annotations.summary/description/runbook`.
   ```powershell
   curl.exe -s "http://127.0.0.1:19095/alerts?limit=5"
   ```
2. **Confirm it is still firing.** Prometheus: `curl.exe -s
   http://127.0.0.1:19090/api/v1/alerts`; Alertmanager:
   `curl.exe -s "http://127.0.0.1:19093/api/v2/alerts?active=true"` (filter by
   alertname). A `resolved` receipt or an alert absent from both means recovery
   — verify the underlying metric and close.
3. **Open the right runbook:**
   - `SLO*` burn alerts → [`slo-runbook.md`](slo-runbook.md) (per-SLO sections);
     board `http://127.0.0.1:13000/d/edap-slo`.
   - `Platform*` → `platform-*.md` in this directory (DLQ, gateway 5xx,
     retries, stalled, lag-exporter, consumer down).
   - `Kafka*` → `docs/tier3.md` and the Kafka runtime board
     (`http://127.0.0.1:13000/d/edap-kafka-runtime`).
4. **Diagnose.** Metrics via Prometheus/Grafana; logs via Loki (`docs/logs.md`):
   `{service="gateway"}`, `{service="aggregator"}`, `{service="executor"}`;
   DLQ poison lines via
   `{service="aggregator"} |~ "dead-lettering|record moved to dead_letter"`.
   Kind pod logs are not in Loki — use `kubectl -n edap logs ...`.
5. **Mitigate** using the specific runbook. Do not silence pages by editing
   rules/thresholds; if the threshold is wrong, change
   `scripts/slo_build_rules.py` / the rule file and update docs in the same
   change. Do not restart Kafka/Redis/aggregator casually while the pipeline is
   live; prefer the narrowest reversible action.
6. **Verify recovery:** alert absent from Prometheus, Alertmanager shows
   resolved, a `resolved` receipt arrives at the sink, and the SLO board's
   burn/lag panel is back under threshold. Record what you did (sink file +
   `eval/results/slo-*` are the evidence trail; `logs/paging/drills/` for
   drills).
7. **If an incident is warranted** (the page indicates user-visible impact),
   open it through the normal channel; the paging route deliberately does not
   create one. Do not add Platform*/SLO* names to the gateway matcher unless you
   intend those alerts to create incidents and trigger the agent.

## Verification and live drill summary

Drill details/procedure: [`paging-drill.md`](paging-drill.md). Evidence:
`eval/results/slo-paging-drill.json` / `.md`, `logs/paging/alerts.jsonl`,
`logs/paging/drills/<ts>/`.

- **Route:** applied 14:39–14:41 UTC, reload 61.3s, 35/35 live route tests;
  backup + diff in `logs/paging/backup/` and `logs/paging/route.diff`.
- **Fault chain:** unchanged and verified live after the change —
  `KubePodCrashLoopFault`/`KubePVCPendingFault` on the `webhook` receiver and
  gateway `raw event accepted` lines for *Fault alerts (13 in the window after
  the route apply, captured in the drill's `fault_chain`/`gateway_isolation`).
- **Pages (firing receipts, receiver `paging`):**
  - `2026-12-19T14:45:51.334Z` — `PlatformAggregatorDLQGrowth` (from the 4-record
    poison burst; dead-letter offset 1 → 5)
  - `2026-12-19T14:47:59.682Z` — `SLOAggregatorSettleHealthFastBurn`
    (`slo_id=aggregator-settle-health`, `slo_burn=fast`, severity `critical`;
    real Prometheus burn, no synthetic alert injected)
  - `2026-12-19T14:49:22.000Z` — `KafkaExporterDown` (host `edap-kafka-exporter`
    stopped ~80s, then restarted; `up=1` recovered)
- **Isolation:** no Platform*/SLO*/Kafka* drill alert appears in the gateway
  logs; only concurrent real *Fault traffic did. No incident/action was created
  by the poison records.
- **Residue:** 4 poison records remain in `dead_letter` (offset 1 → 5); they are
  traceable and not replayed. `kafka-exporter` is back up; the host
  aggregator/gateway/Kafka/Redis were not restarted. The sink is left running
  (`logs/paging/alert_sink.pid`) so future pages are recorded.
- **Resolved notifications** (`receiver=paging`, `status=resolved`):
  `KafkaExporterDown` at `14:50:22.012Z`, `PlatformAggregatorDLQGrowth` at
  `14:50:51.341Z`, `SLOAggregatorSettleHealthFastBurn` at `14:50:59.681Z` —
  all three arrived within ~10–30s of Prometheus marking the alerts inactive;
  resolution wait in the drill took 73.7s total, `all_resolved=true`.

## Troubleshooting

| Symptom | Check |
|---|---|
| Alertmanager shows a Platform*/SLO* alert but sink receives nothing | Is the sink running (`/health`)? Can the AM pod reach `host.docker.internal:19095`? `curl /api/v2/status` shows the paging route? `amtool config routes test` on `/etc/alertmanager/config_out/alertmanager.env.yaml` for the alertname. AM pod logs for webhook errors. |
| `curl :19095/health` fails | Sink process dead (`logs/paging/sink.err.log`, PID file); port conflict (`Get-NetTCPConnection -LocalPort 19095`); restart it. |
| Alert goes to `null` instead of `paging` | Name must match `Platform.*|Kafka.*|SLO.*`; check `amtool config routes test --config.file=/etc/alertmanager/config_out/alertmanager.env.yaml alertname=<name>`; check the reload happened (`/api/v2/status` `config.original`). |
| Alert goes to gateway unexpectedly | It is one of the 8 `*Fault` names (first route); that is the fault chain working as designed. A `KubeKafkaConsumerLagFault`/`KubeHTTP5xxFault`/`VLLMTTFTDegradation` page in the gateway is expected. |
| Secret edited but Alertmanager still on old config | The operator's config-reloader can take up to ~60s to notice; poll `/api/v2/status`. If it never reloads, check `kubectl -n monitoring logs alertmanager-...-0 -c config-reloader`; re-run `paging_apply_route.py` (idempotent) or `--rollback`. |
| `amtool` says `/tmp` read-only | The Alertmanager root fs is read-only; use `/etc/alertmanager/config_out/alertmanager.env.yaml` (live) or pipe a proposed config to `/dev/stdin` as the apply script does. |
| A resolved receipt arrives shortly after recovery (observed 10–30s) | Expected: Prometheus sends a resolved alert to Alertmanager, which forwards it because `send_resolved: true`. `resolve_timeout: 5m` only delays resolution of alerts that stop being sent without a resolved notification. |

## Gaps / limitations

- Local sink only: JSONL file, no human on-call integration, no ack/escalation,
  no auth/TLS, no retention/rotation (file grows; archive it periodically).
- No dedupe beyond Alertmanager grouping (`alertname`/`namespace`/`pod`) and
  `repeat_interval: 1h`; a firing alert repeats hourly while active.
- The route change was applied as a secret patch + values update, not a Helm
  upgrade (no chart repo configured); the values file is aligned, so a future
  upgrade reproduces it. Verify after any `helm upgrade` with
  `scripts/paging_apply_route.py --dry-run`.
- Platform*/Kafka*/SLO* pages do not create EDAP incidents; if you want them
  to, changing the gateway matcher (or adding a route to `webhook`) is a
  separate decision with incident-noise consequences.
- Resolved notifications work in the drill, but the sink has no separate
  recovery workflow/ack; the `resolved` receipt is the only signal. The global
  `resolve_timeout: 5m` was left unchanged; it only matters for alerts that
  disappear without a resolved notification (e.g. if Prometheus itself is
  down).
- The drill leaves dead-letter residue and briefly stopped kafka-exporter (see
  above); clean-up/revert commands are in `docs/slo.md`.

## Related

- `docs/slo.md` — SLO objectives, SLI definitions, what is NOT measured, evidence.
- `runbooks/operations/slo-runbook.md` — per-SLO response.
- `runbooks/operations/paging-drill.md` — reproducible drill.
- `scripts/alert_sink.py`, `scripts/paging_apply_route.py`, `scripts/paging_drill.py`.
- `deploy/helm/kube-prometheus-stack-values.yaml` (paging route/receiver),
  `logs/paging/backup/`, `logs/paging/route.diff`.
