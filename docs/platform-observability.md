# Tier 2 platform self-observability — alerts, runbooks and drills

_Status (2026-12-19): **complete.** `alerts/platform-rules.yaml` (new
PrometheusRule, group `platform-self`, 6 rules) is applied live; Prometheus
loads all 6 with `health=ok`; 2 rules were triggered and resolved live
(`PlatformAggregatorDLQGrowth`, `PlatformLagExporterDown`); the other 4 are
loaded-only with documented triggers; the 6 runbooks are under
`runbooks/operations/platform-*.md`; Alertmanager routing was left unchanged.
Evidence: [`eval/results/k6-alert-drills.md`](../eval/results/k6-alert-drills.md),
[`k6-alert-drills.json`](../eval/results/k6-alert-drills.json), and gitignored
`logs/k6/drills-*/`._

This complements the *fault-scenario* alerts in `alerts/k8s-fault-rules.yaml`
and the *Kafka runtime* alerts in `alerts/tier3-kafka-runtime.yaml`. Those
watch simulated Kubernetes/vLLM faults and broker/consumer-group health; the
platform rules watch the pipeline that runs the EDAP system itself: gateway
webhook failures, aggregator DLQ/retries/stalls, the lag-exporter, and the
agent/executor consumers.

## Deliverables

| Path | What |
|---|---|
| `alerts/platform-rules.yaml` | New `PrometheusRule` `monitoring/platform-rules`, group `platform-self`, 6 alerts, `interval: 15s` |
| `runbooks/operations/platform-*.md` | One runbook per alert (when it fires, diagnosis, response, evidence, verification, drill status, related) |
| `scripts/k6_platform_drill.py` | Reproducible drills: DLQ poison (`--mode dlq`), lag-exporter stop/start (`--mode lag-exporter-down`), `--mode all`, `--resolve`, `--reuse-dlq` |
| `eval/results/k6-alert-drills.json` / `.md` | Drill evidence: rules, route, alert state transitions, Alertmanager payloads, offsets, logs |
| `docs/loadtest.md` | k6 load test; the 300-event clean run did not fire any platform alert |
| `docs/platform-observability.md` | This document |

## Alert catalog

All rules are in `alerts/platform-rules.yaml`, group `platform-self`, namespace
`monitoring`, labels `release: monitoring` + `app.kubernetes.io/part-of: edap`,
and each alert carries `severity`, `component`, `team: platform` and a
`runbook` annotation. `for` is shown in seconds.

| # | Alert | Expression (summary) | for | Source metric | Runbook | Live status |
|---|---|---|---|---|---|---|
| 1 | `PlatformGatewayWebhook5xx` | 5xx/503-result ratio > 5% over 2m **and** >= 3 failed requests | 30s | `edap_gateway_webhook_requests_total{result=~"produce_error\|internal_error"}` vs all webhook results | [platform-gateway-webhook-5xx.md](../runbooks/operations/platform-gateway-webhook-5xx.md) | loaded-only |
| 2 | `PlatformAggregatorDLQGrowth` | `sum(increase(edap_aggregator_dead_letters_total[5m])) > 0` | 0s | aggregator `dead_letters_total` | [platform-aggregator-dlq-growth.md](../runbooks/operations/platform-aggregator-dlq-growth.md) | **fired + resolved live** |
| 3 | `PlatformAggregatorRetryErrors` | `sum(increase(edap_aggregator_retries_total[5m])) > 2` | 1m | aggregator `retries_total` | [platform-aggregator-retry-errors.md](../runbooks/operations/platform-aggregator-retry-errors.md) | loaded-only |
| 4 | `PlatformAggregatorStalled` | host group lag > 20 **and** 0 processed records in 2m | 1m | `edap_consumer_lag{group="aggregator"}` + `edap_aggregator_events_processed_total{instance="host.docker.internal:9102"}` | [platform-aggregator-stalled.md](../runbooks/operations/platform-aggregator-stalled.md) | loaded-only |
| 5 | `PlatformLagExporterDown` | host static target `up == 0` **or** kind target `up == 0` | 1m | `up{job="edap-go-services",instance="host.docker.internal:9103"}` / `up{job="edap-lag-exporter"}` | [platform-lag-exporter-down.md](../runbooks/operations/platform-lag-exporter-down.md) | **fired + resolved live** |
| 6 | `PlatformAgentExecutorConsumerDown` | `members == 0` **and** lag > 0 for `agent-k8s`/`executor` | 2m | `kafka_consumergroup_members` + `kafka_consumergroup_lag` | [platform-agent-executor-consumer-down.md](../runbooks/operations/platform-agent-executor-consumer-down.md) | loaded-only |

## Non-duplication review vs existing rules

Reviewed `alerts/k8s-fault-rules.yaml` (8 alerts) and
`alerts/tier3-kafka-runtime.yaml` (5 alerts), plus all PrometheusRules loaded
in kind. No alert name collides with any existing rule (the repo has no duplicate
`- alert:` names; the cluster-wide duplicate-name report contains only
kube-prometheus-stack built-ins such as `Watchdog`/`KubeAPIErrorBudgetBurn`,
none of ours). The expressions were chosen to be complementary, not copies:

| Existing rule | What it covers | Why the platform rule is different |
|---|---|---|
| `KubeKafkaConsumerLagFault` (`alerts/k8s-fault-rules.yaml`) | host group `aggregator`, `edap_consumer_lag` sum > 100 for 30s | `PlatformAggregatorStalled` fires at lag > **20** only when the aggregator has processed **zero** records in 2m (stall, not just backlog), and it works when the aggregator's metrics target is stale (the `or on() vector(0)`); below lag 100 the fault rule is silent. Above lag 100 both fire — intentional escalation, and the runbooks say so. |
| `KafkaConsumerGroupLagHigh` (`alerts/tier3-kafka-runtime.yaml`) | kind groups `aggregator-k8s\|agent-k8s\|executor`, `kafka_consumergroup_lag` > 150 for 30s | `PlatformAgentExecutorConsumerDown` is about **membership** (`members == 0` and lag > 0 for 2m) for `agent-k8s`/`executor`, regardless of lag size, and deliberately excludes `aggregator-k8s` (KEDA scales it to 0 at idle). A lag > 150 event with a healthy member is covered only by the Tier 3 rule. |
| `KubeHTTP5xxFault` (`alerts/k8s-fault-rules.yaml`) | fault-http `/api` 5xx ratio (injected fault) | `PlatformGatewayWebhook5xx` is the gateway's own webhook result ratio (`produce_error` -> 503, `internal_error` -> 500) on `:9101`; it does not look at `/api` or fault-http. |
| `KafkaExporterDown` (`alerts/tier3-kafka-runtime.yaml`) | `up{job="kafka-exporter"} == 0` | `PlatformLagExporterDown` is the separate lag-exporter (`:9103` host static target and kind `edap-lag-exporter` ServiceMonitor), not the kafka-exporter. Different process, different failure mode. |
| — | no existing rule | `PlatformAggregatorDLQGrowth`, `PlatformAggregatorRetryErrors`, `PlatformGatewayWebhook5xx` are new signals; no rule in the repo referenced `edap_aggregator_dead_letters_total`, `edap_aggregator_retries_total` or `edap_gateway_webhook_requests_total` before this change. |

`agent-k8s` is the only live agent consumer group in the broker (the legacy
`agent` group does not exist), so the existing `KafkaConsumerGroupLagHigh` filter
`aggregator-k8s|agent-k8s|executor` already covers agent/executor *lag*. We
therefore did **not** add a second lag-threshold rule for them; rule 6 adds the
missing consumer-down signal instead. The runbook explains this explicitly.

## Routing (Alertmanager unchanged)

The Alertmanager config in `deploy/helm/kube-prometheus-stack-values.yaml` was
**not** modified. Its default receiver is `null`; the only webhook route matcher
remains:

```
- alertname=~"KubePodPendingFault|KubePodCrashLoopFault|KubePodImagePullFault|KubePodOOMKilledFault|KubePVCPendingFault|KubeKafkaConsumerLagFault|KubeHTTP5xxFault|VLLMTTFTDegradation"
```

Consequences (by design, same as Tier 3):

- `Platform*` alerts fire in Prometheus and are visible in Alertmanager, but
  land on the `null` receiver: they are **not** sent to the gateway and do
  **not** create incidents. This keeps the fault/incident evaluation data clean
  and avoids the platform alerting about itself creating new incidents.
- Verified live: for both fired drills Alertmanager reported `state=active` with
  `receivers: [{"name":"null"}]`; the `incidents` topic did not grow from the
  platform drills (the DLQ poison creates no incident; the lag-exporter drill
  creates nothing).
- The drill script records the Alertmanager config hash, the matcher line and
  that no `Platform*` name appears in the config
  (`eval/results/k6-alert-drills.json` -> `route`).
- To page/create incidents for platform alerts later, add the 6 `Platform*`
  names to that matcher (and decide whether the agent should diagnose platform
  incidents); that is a one-line values change + `helm upgrade`, deliberately
  out of scope here.

## Metrics used (and label caveats)

| Metric | Endpoint | Notes |
|---|---|---|
| `edap_gateway_webhook_requests_total{result}` | host gateway `:9101` (job `edap-go-services`, instance `host.docker.internal:9101`); kind gateway job `edap-gateway` | `result` = `accepted` (202), `produce_error` (503), `internal_error` (500), `bad_request` (400/413) |
| `edap_gateway_events_produced_total{type}`, `edap_gateway_produce_errors_total{type}` | gateway `:9101` | per event type; not used in the rules but cited in diagnosis |
| `edap_aggregator_events_processed_total{outcome}` | aggregator `:9102` (host `edap-go-services`; kind job `edap-aggregator` when replicas > 0) | `outcome` = `processed`/`suppressed`/`duplicate` |
| `edap_aggregator_dead_letters_total`, `edap_aggregator_retries_total` | aggregator `:9102` | **every** Go process registers these at 0; the job filter and sums are safe because only the aggregator can increment them |
| `edap_consumer_lag{group,topic,partition}` | host lag-exporter `:9103` (`group=aggregator`) and kind lag-exporter (job `edap-lag-exporter`, `group=aggregator-k8s`) | `group="aggregator"` is the host aggregator only |
| `kafka_consumergroup_lag{consumergroup,topic,partition}`, `kafka_consumergroup_members{consumergroup}` | kafka-exporter `:9308` (job `kafka-exporter`) | groups: `aggregator`, `aggregator-k8s`, `agent-k8s`, `executor`, plus legacy `eval-*`/`agent-verify-cli` groups that are ignored |
| `up{job,...}` | Prometheus self-metric | static targets for `edap-go-services`; ServiceMonitor targets for kind (`edap-gateway`, `edap-aggregator`, `edap-lag-exporter`, `edap-tool-service`, `edap-fault-http`); `kafka-exporter` |

The `edap_*` metrics are one shared registry: every Go service exposes all
`edap_*` series (zeros for the metrics it does not touch). The alert expressions
therefore either filter the aggregator (job/instance) or rely on sums where only
the aggregator increments. `edap_aggregator_events_processed_total` for the
"no processing" check is filtered to `job="edap-go-services",
instance="host.docker.internal:9102"` so the kind aggregator's counters cannot
mask a host stall.

## Apply and verify

```powershell
$env:NO_PROXY='127.0.0.1,localhost'
kubectl apply -f alerts/platform-rules.yaml
# prometheusrule.monitoring.coreprometheus.com/platform-rules created
kubectl -n monitoring get prometheusrule platform-rules
# NAME             AGE
# platform-rules   0s
```

Prometheus (the operator's rule selector is empty, so rules in namespace
`monitoring` are picked up without a Helm upgrade) loaded the group within ~10s:

```
GET http://127.0.0.1:19090/api/v1/rules?type=alert
group platform-self, file /etc/prometheus/rules/prometheus-monitoring-kube-prometheus-prometheus-rulefiles-0/monitoring-platform-rules-1a354228-...yaml, interval 15s
PlatformGatewayWebhook5xx        for=30s  health=ok state=inactive
PlatformAggregatorDLQGrowth      for=0s   health=ok state=inactive
PlatformAggregatorRetryErrors    for=60s  health=ok state=inactive
PlatformAggregatorStalled        for=60s  health=ok state=inactive
PlatformLagExporterDown          for=60s  health=ok state=inactive
PlatformAgentExecutorConsumerDown for=120s health=ok state=inactive
```

The first poll after apply showed `health=unknown`/`lastEvaluation=0001-...`
(not yet evaluated); after the next evaluation all 6 were `health=ok`. No rule
has a `lastError`. The existing rule groups (`k8s-faults`,
`tier3-kafka-runtime`, kube-prometheus-stack built-ins) were unaffected, and the
Prometheus scrape targets were not changed.

Verification queries:

```powershell
curl.exe -s "http://127.0.0.1:19090/api/v1/rules?type=alert"          # group platform-self
curl.exe -s "http://127.0.0.1:19090/api/v1/alerts"                    # firing/pending alerts
curl.exe -s "http://127.0.0.1:19093/api/v2/alerts?active=true"        # Alertmanager active (receiver null)
curl.exe -s "http://127.0.0.1:19093/api/v2/status"                    # config/route unchanged
```

## Live drills

Both drills are in `scripts/k6_platform_drill.py`; the evidence is
`eval/results/k6-alert-drills.json` / `.md`. The script first verifies the
`platform-self` group: 6 rules, `missing=[]`, `bad_health=[]`.

### Drill 1 — `PlatformAggregatorDLQGrowth` (poison record -> dead_letter)

- **Injected:** one poison record to `raw_events` (key
  `platform-drill-20261219-120019`, `event_id=platform-poison-20261219-120019`):
  valid JSON deliberately missing `occurred_at`. Producer exit 0.
- **Aggregator:** `raw_events` partition 1 offset 10588; log lines at
  12:00:20.288Z `invalid event, dead-lettering` and 12:00:20.301Z `record moved
  to dead_letter`, `attempts=0`,
  `error="event missing required fields: [occurred_at]"`; `dead_letter` offset
  0 -> 1; `edap_aggregator_dead_letters_total` 0 -> 1;
  `increase(...[5m])` ≈ 1.03–1.04. The dead-letter envelope preserves the
  original under `payload` with `source_topic=raw_events`,
  `consumer_group=aggregator`, `failed_at=2026-12-19T12:00:20.288629422Z`.
- **Alert:** Prometheus `firing` with `value≈1.034`,
  `activeAt=2026-12-19T12:00:36.325473639Z`; Alertmanager `active`,
  `startsAt=2026-12-19T12:00:36.325Z`, `receivers=[{"name":"null"}]`.
- **Resolved:** 12:05:25Z (Prometheus no alert, Alertmanager active 0) when the
  poison aged out of the 5-minute `increase` window.
- **Note on evidence capture:** the first script attempt produced the poison;
  the record was already dead-lettered and the alert fired, but the script's
  post-produce kafka-exporter poll hit a transient read timeout before it could
  write results. `kafka_snapshot()` now retries transient exporter timeouts, and
  the evidence was captured with `--reuse-dlq` from that same real poison (no
  second poison was produced). The dead-letter envelope, logs, offsets and alert
  state are real; only the capture mode is "reuse".
- **Side effects:** one poison record in `raw_events` and one dead-letter
  envelope in `dead_letter` (both left for traceability; not deleted). No
  incident, no action, no service restart. Replaying the record requires a
  corrected payload (or `cmd/dlq-replay`, which repairs missing fields and adds
  a fresh `occurred_at`).

### Drill 2 — `PlatformLagExporterDown` (stop/start only the host lag-exporter)

- **Injected:** `docker stop edap-lag-exporter-1` at 12:05:26Z (exit 0); nothing
  else touched (aggregator, gateway, Kafka, Redis, agent, kind all kept
  running).
- **Signal:** host target `up{job="edap-go-services",
  instance="host.docker.internal:9103"}` 1 -> **0**; the kind lag-exporter
  target `up{job="edap-lag-exporter"}` stayed **1** throughout (separate
  process).
- **Alert:** `pending` at 12:05:37Z (`activeAt=12:05:36.325Z`); `firing` at
  **12:06:38Z** (value 0); Alertmanager `active`, `startsAt=12:06:36.325Z`,
  `receivers=[{"name":"null"}]`.
- **Recovery:** `docker start edap-lag-exporter-1` at 12:06:39Z (exit 0); host
  target scraped `up=1` again by 12:06:48Z; alert **resolved at 12:06:53Z**
  (Prometheus none, Alertmanager active 0); container `Up`. No other alert
  fired; the aggregator and Kafka were unaffected (only `edap_consumer_lag` was
  stale during the ~90s window).
- **Side effect:** host lag-exporter restarted (stateless); ~90s with
  `edap_consumer_lag` stale/absent, during which `KubeKafkaConsumerLagFault` and
  `PlatformAggregatorStalled` were blind for the host group (no backlog existed).
  `edap_aggregator_lag_poll_errors_total` resets with the process.

## Threshold rationale / false-positive notes

- **DLQ (`> 0`, no `for`)**: in normal operation dead letters are zero; any
  poison or retry exhaustion is worth a look. The 5-minute `increase` window
  means the alert stays firing for ~5 minutes after the last dead letter and
  resolves on its own; this is intended (DLQ records require an operator), and
  the drill measured exactly that (12:00:36 -> 12:05:25). It does not page
  repeatedly for one record beyond the window.
- **Retries (`> 2` in 5m, `for: 1m`)**: a single transient retry is normal
  (backoff 200ms/400ms); more than two in 5 minutes held for 1 minute means a
  dependency is unhealthy. Retry exhaustion is caught by the DLQ rule.
- **Stalled (lag > 20 + 0 processed in 2m, `for: 1m`)**: idle lag is 0, so an
  idle consumer does not fire; processing any record in the window keeps the
  rule quiet even with backlog (that is a throughput/backlog issue, covered by
  `KubeKafkaConsumerLagFault` above 100). The host aggregator is always on, so
  lag > 20 with no processing for 2m is genuinely abnormal. The `or on()
  vector(0)` ensures a dead aggregator (stale metrics target) still fires when
  lag is below 100. The kind aggregator is intentionally excluded (KEDA 0 at
  idle; lag > 150 with a member is `KafkaConsumerGroupLagHigh`).
- **Lag exporter (`up == 0`, `for: 1m`)**: the host static target stays in the
  scrape config, so `up=0` is reliable when the container is stopped/crashed.
  The kind target is not covered if the whole kind deployment disappears
  (no `up` series -> `== 0` is empty); the kind deployment is expected to stay
  installed. `PlatformLagExporterDown` does not distinguish "exporter down"
  from "Kafka unreachable from the exporter" — both make `up=0`; the runbook
  distinguishes them.
- **Consumer down (`members == 0` + lag > 0, `for: 2m`)**: `agent-k8s` and
  `executor` are expected to have one live member each. `aggregator-k8s` is
  excluded because 0 members is normal when KEDA is idle. A pod restart shorter
  than 2 minutes does not page. Limitation: an agent consumer that is *alive*
  (member 1) but stuck on LLM/MCP retries is not caught by this rule; its lag
  grows and `KafkaConsumerGroupLagHigh` catches it only above 150. A lower
  agent-lag rule was intentionally not added to avoid duplicating the Tier 3
  rule and paging on normal bursts.
- **Gateway 5xx (ratio > 5% + >=3 in 2m, `for: 30s`)**: the minimum count
  prevents a single failure on a quiet gateway from paging; a real Kafka
  produce outage at normal traffic produces many 503s. With zero traffic there
  is no numerator/denominator series, so no alert (gateway target-down is not a
  platform rule here; Prometheus `TargetDown` for the `edap-go-services` job
  covers a dead scrape target as a generic alert).

## Gaps and limitations

- **4 of 6 rules are loaded-only**: `PlatformGatewayWebhook5xx` (needs a Kafka
  produce failure), `PlatformAggregatorRetryErrors` (needs Redis/Kafka
  dependency failure), `PlatformAggregatorStalled` (needs the host aggregator
  stopped/stuck with lag > 20), `PlatformAgentExecutorConsumerDown` (needs the
  live agent or executor scaled down/stopped with backlog). Triggering them
  would disturb the live host pipeline or stop the agent; each runbook
  documents a bounded safe-ish drill for a quiet window. All four evaluate
  `health=ok`, `state=inactive`.
- **Routing is `null`** (route unchanged): platform alerts do not create
  incidents or page anyone; they are visible in Prometheus/Alertmanager only.
  Extending the webhook matcher is a documented one-line follow-up, not part of
  Tier 2.
- **No notification integration / on-call paging / silences** for platform
  alerts; the "consumer" is the Prometheus/Alertmanager UI and the runbooks.
- **DLQ alert lingers ~5 minutes** by design (5m `increase` window); it is not
  a "resolved immediately after replay" signal. Replaying a DLQ record does not
  decrement the counter; resolution only follows the window.
- **Agent stuck (members=1, lag 1–149)** is not covered by a platform rule; it
  relies on `KafkaConsumerGroupLagHigh` (>150) and `PlatformAggregatorStalled`
  (host only). A future "agent processing stalled" rule (e.g. `incidents` lag
  > 0 and `increase(actions)` == 0 for N minutes) would close this, but it
  overlaps the Tier 3 lag rule and was left out to avoid duplicate paging.
- **Kind lag-exporter disappearance** (helm uninstall / deployment deleted) is
  not caught by `up == 0` (no series); only a target that exists and is down is.
  The host static target is always present.
- **No gateway target-down / scrape-failure platform rule**; Prometheus's
  generic `TargetDown`/`Watchdog` alerts are outside this group (and currently
  firing for unrelated infra components in this kind cluster; see the load-test
  report's `alerts.firing_before/after`, e.g. `etcdMembersDown`, `Watchdog`,
  `TargetDown` — these pre-date and are unrelated to this task).
- **No Grafana panel/dashboard for the platform rules** was added (out of scope
  for this task; the existing boards show the underlying metrics: gateway
  requests, aggregator outcomes/DLQ/retries, consumer lag).
- **No automated unit test of the rule expressions**; they were validated by
  live PromQL evaluation before apply, by Prometheus `health=ok`, and by two
  live drills. Four remain unexercised live (above).
- **DLQ drill evidence is partly reuse-mode** (first attempt's poll timeout after
  the poison had already fired the alert); the underlying poison, envelope,
  logs, offsets, activeAt and resolution are real and timestamped. The script
  now retries exporter timeouts.
- **Dedup/grouping**: each platform alert has distinct labels; Alertmanager
  groups by `alertname`/`namespace`/`pod` (default), so `Platform*` alerts sit
  in their own groups on the `null` receiver. No inhibition rules were added.
- **`PlatformAggregatorStalled` uses a 2m no-processing window**; a brief stall
  <2m does not alert. The 1m `for` plus 15s eval cadence means ~3 minutes from
  stall to firing; `KubeKafkaConsumerLagFault` (30s) fires earlier when lag
  exceeds 100.

## Cleanup / revert

```powershell
kubectl delete -f alerts/platform-rules.yaml
# Prometheus drops the platform-self group on the next reload; other rule groups
# are untouched. The Alertmanager route was never changed.
```

The runbooks and docs can stay (they are useful even if the rules are removed).
Drill residue: one poison record in `raw_events` (offset p1/10588) and one
dead-letter envelope (`dead_letter` offset 0) remain; the host lag-exporter was
restarted and is healthy; the k6 load run left 300 raw records, 6 incidents and
6 pending actions (see `docs/loadtest.md`). No services were stopped or
reconfigured for the rules, no Alertmanager/Helm/Prometheus values were changed,
and no eval result files were touched.

Resting state verified after both drills (12:08Z): 0 active `Platform*` alerts in
Prometheus and Alertmanager; `Platform*` absent from the Alertmanager config;
ScaledObject `edap-aggregator` annotations back to Helm-only with
`Paused=False` (`ScaledObjectUnpaused`), `Active=False`, 0 replicas;
`edap-lag-exporter-1` `Up` with host/kind targets `up=1`; aggregator, `agent-k8s`
and `executor` lag 0; `aggregator-k8s` lag 1 from the poison record (below the
KEDA activation threshold of 50, so the kind aggregator stays idle); `dead_letter`
offset 1; `raw_events` 29,310 records total.

## Related

- `docs/loadtest.md` — k6 run; clean 300-event run produced 300 × 202, 0 503, 0
  dead letters, 0 retries, host lag peak 0; the platform rules were applied
  after the load run and did not fire for it.
- `docs/tier3.md` — Kafka runtime alerts, the dual-aggregator property,
  lag-exporter design and the Tier 3 drill patterns.
- `alerts/k8s-fault-rules.yaml`, `alerts/tier3-kafka-runtime.yaml` — untouched.
- `runbooks/operations/incident-triage.md`, `capacity-planning.md` — existing
  human/agent operations runbooks; the new platform runbooks live alongside
  them.
- `eval/results/k6-alert-drills.{json,md}` — drill evidence.
