# SLO burn-alert runbook (P1 observability)

Companion to `docs/slo.md` (objectives, SLIs, measurement windows, limits) and
`alerts/slo-rules.yaml` (the 12 burn alerts + 66 recording rules).

**Who pages you:** Alertmanager receiver `paging` → the local sink
`scripts/alert_sink.py` (`logs/paging/alerts.jsonl`, `http://127.0.0.1:19095`).
The paging route matches `Platform.*|Kafka.*|SLO.*`; SLO alerts do **not** go to
the gateway and do **not** create EDAP incidents. Paging operations (start/stop
sink, route backup/rollback, destination swap) are in
[`paging.md`](paging.md).

## 0. First 5 minutes (any SLO burn alert)

1. **Confirm the page is real and current.** The sink stores the Alertmanager
   payload: `curl -s http://127.0.0.1:19095/alerts?limit=5` (or the last lines
   of `logs/paging/alerts.jsonl`). Check the alert name, `slo_id`, `slo_burn`,
   `severity`, `startsAt`. A receipt with `status: resolved` is a recovery
   notice; no action needed beyond confirming the SLI recovered.
2. **Open the SLO board:** `http://127.0.0.1:13000/d/edap-slo` (Grafana
   `admin`/`aiops`, local dev). Read the 7-day SLI, error-budget remaining and
   the four burn curves (1h/5m fast, 6h/30m slow). The burn alert only fires
   when **both** windows are above the threshold for the hold time:
   - **Fast** (`*FastBurn`, `severity=critical`, `for: 2m`): 1h burn > 14.4x
     **and** 5m burn > 14.4x. Budget gone in <12h if sustained.
   - **Slow** (`*SlowBurn`, `severity=warning`, `for: 15m`): 6h burn > 6x
     **and** 30m burn > 6x. Budget gone in ~28h if sustained.
3. **Check whether the short windows are still burning.** On the board, look at
   the 5m / 30m burn lines and the 5m/1h SLI panels. A historical burn that has
   already recovered will clear on its own (fast: after the 5m window drains;
   slow: after the 30m short window drains), and a `resolved` receipt follows
   shortly after Prometheus marks the alert inactive. Do not "fix" a recovered
   alert by changing rules or thresholds.
4. **Find the matching SLO section below**, run its diagnosis, and verify
   recovery using the "Verify" checklist. Record what you changed in the
   incident/notes; the sink file and `eval/results/slo-*` are the evidence trail.
5. **If the burn is a consequence of a different, faster alert** (e.g.
   `KubeKafkaConsumerLagFault`, `KafkaExporterDown`, `PlatformAggregatorDLQGrowth`),
   treat that alert's runbook as the primary response. The SLO burn is the
   budget-level view; the threshold alerts fire earlier and are listed in
   `docs/slo.md` ("Non-duplication").

Useful PromQL (through the port-forward at `http://127.0.0.1:19090`):

```promql
# current SLIs (7d and short windows) for one SLO
edap:slo_aggregator_settle_health:ratio_7d
edap:slo_aggregator_settle_health:ratio_1h
edap:slo_aggregator_settle_health:burn_1h
edap:slo_aggregator_settle_health:error_budget_remaining

# every SLO's 7d burn (1x = budget exhausted over 7d)
{__name__=~"edap:slo_.*:burn_7d"}
# firing SLO alerts
curl.exe -s http://127.0.0.1:19090/api/v1/alerts
# Alertmanager active alerts and the route tree
curl.exe -s http://127.0.0.1:19093/api/v2/alerts?active=true
```

Logs (Loki, Grafana datasource `loki` / `http://127.0.0.1:3100`, see
`docs/logs.md`):

```logql
{job="edap-docker", service="gateway"} | json | level="ERROR"
{job="edap-docker", service="aggregator"} |~ "dead-letter|retry|failed"
{job="edap-docker", service="executor"} |~ "failed|error|pending_approval"
```

> The logs do **not** contain a `trace_id` today, so there is no one-click
> log→trace link. Correlate by service + timestamp with the Tempo board
> (`edap-tracing`); see `docs/logs.md`.

---

## SLO-1: gateway-webhook-availability

- **Alert names:** `SLOGatewayWebhookAvailabilityFastBurn` (critical, 2m),
  `SLOGatewayWebhookAvailabilitySlowBurn` (warning, 15m)
- **SLI:** `accepted / (accepted + produce_error + internal_error)` on the host
  Compose gateway (`edap_gateway_webhook_requests_total{job="edap-go-services"}`).
  `accepted` = HTTP 202 (all events produced); `produce_error` = 503 (Kafka
  produce failed); `internal_error` = 500 (normalize/encode/validate bug).
  `bad_request` (400/413) is excluded: client error, not availability.
- **Objective:** 99.5% over 7d (budget 0.5% = 50m24s of full outage / 0.5% of
  webhook requests). Fast burn fires at >7.2% error ratio in both 1h and 5m
  **and** at least 2 failed requests in the 5m window (so one isolated 503 at
  very low traffic does not page).
- **Likely causes:** Kafka broker down/unreachable from the gateway (503s),
  Alertmanager webhook payload/shape bug or gateway validation bug (500s), a
  burst of alerts hitting an unhealthy gateway, an Alertmanager retry storm.
- **Diagnose:**
  - `sum by (result) (rate(edap_gateway_webhook_requests_total{job="edap-go-services"}[5m]))`
    — which `result` is failing; compare with `edap_gateway_produce_errors_total{type}`.
  - `up{job="edap-go-services",instance="host.docker.internal:9101"}` and
    `min(kafka_brokers)` / `up{job="kafka-exporter"}` — is the broker reachable?
  - Loki: `{service="gateway"} |= "produce raw event failed"` and
    `{service="gateway"} | json | level="ERROR"`; the JSON line carries
    `event_id`, `type`, `fingerprint`.
  - `docker ps --filter name=edap-kafka` / `docker logs edap-kafka --tail 80`
    and `docker logs edap-gateway-1 --tail 80`.
  - Alertmanager UI/API (`http://127.0.0.1:19093`) for failed notifications.
- **Mitigate:** restore Kafka connectivity / restart the broker if down; if the
  gateway is wedged, restart the stateless gateway container
  (`docker restart edap-gateway-1`); for a 500, fix the input or gateway bug
  before retrying (Alertmanager retries 503 but not 500). Do not edit rule
  thresholds to silence the page.
- **Verify:** `ratio_5m` back to 100%, `burn_5m`/`burn_1h` below 14.4x,
  `error_budget_remaining` stable, sink receives a `resolved` notification.
  The existing `PlatformGatewayWebhook5xx` rule (≥3 failures, >5% over 2m) is
  the faster warning; if it fired too, follow
  `platform-gateway-webhook-5xx.md`.

## SLO-2: aggregator-settle-health

- **Alert names:** `SLOAggregatorSettleHealthFastBurn`,
  `SLOAggregatorSettleHealthSlowBurn`
- **SLI:** `(processed + suppressed + duplicate) / (processed + suppressed +
  duplicate + dead_letters)` on the host aggregator
  (`instance="host.docker.internal:9102"`). `dead_letter` = poison record
  (attempts=0) or retry exhaustion; retries that later settle count as good.
- **Objective:** 99.5% over 7d (budget 0.5% of settled records). Fast burn =
  error ratio >7.2% in 1h and 5m; slow burn = >3% in 6h and 30m.
- **Likely causes:** poison records (invalid JSON/schema/missing fields),
  producer bugs emitting malformed events, Redis/Kafka dependency failures
  exhausting retries (`RETRY_MAX_ATTEMPTS=3`), DLQ replay of bad payloads.
- **Note on the SLO vs the platform rule:** `PlatformAggregatorDLQGrowth` fires
  on **any** dead letter (for 0s); the SLO only burns when dead letters are a
  material share of settled traffic. At low traffic a single dead letter can
  consume >7.2% of the 1h window and fast-burn too; at higher traffic it takes
  a burst. Both alerts page the same sink; the platform rule is the faster
  signal and its runbook (`platform-aggregator-dlq-growth.md`) is primary.
- **Diagnose:**
  - `sum by (outcome) (rate(edap_aggregator_events_processed_total{instance="host.docker.internal:9102"}[5m]))`
    and `sum(increase(edap_aggregator_dead_letters_total{instance="host.docker.internal:9102"}[5m]))`;
    `edap:slo_aggregator_settle_health:ratio_1h` / `burn_1h`.
  - Loki: `{service="aggregator"} |~ "dead-letter|dead_letter|retry|failed"`;
    the live drill's poison lines show `invalid event, dead-lettering` and
    `record moved to dead_letter` with the event id.
  - Inspect the `dead_letter` topic: envelope has `source_topic`,
    `consumer_group`, `attempts`, `error`, `failed_at` and the original payload.
  - Check Redis (`docker exec edap-redis redis-cli ping`) and Kafka reachability
    for retry-exhaustion cases.
- **Mitigate:** fix the producer/payload; for a retry-exhaustion cause, restore
  Redis/Kafka; replay corrected records with `cmd/dlq-replay` (it repairs
  missing fields and adds a fresh `occurred_at`). Dead letters are never
  silently dropped; leave the raw envelopes for traceability until replayed.
- **Verify:** no new dead letters (offset stable), `ratio_5m` = 100%, burn
  windows below threshold once the poison ages out of the 5m/1h windows
  (the 1h window keeps the error ratio elevated for up to 1h, but fast burn
  resolves when the 5m short window clears; slow burn needs >3% over 6h).
  The 7d budget recovers as the dead letters age out of the 7d window.

## SLO-3: kafka-broker-availability

- **Alert names:** `SLOKafkaBrokerAvailabilityFastBurn`,
  `SLOKafkaBrokerAvailabilitySlowBurn`
- **SLI:** `min(kafka_brokers) > 0` (1 = at least one active broker reported by
  kafka-exporter; single-node KRaft Compose broker). If the exporter is
  unscraped the SLI is **absent** (unknown), not silently good;
  `KafkaExporterDown` pages that case.
- **Objective:** 99.5% over 7d (budget 0.5% of time).
- **Likely causes:** Kafka container down/restarting, broker unreachable from
  kafka-exporter (network/listener issue), exporter broken so `kafka_brokers`
  is 0 while the broker is up.
- **Diagnose:** `kafka_brokers`, `up{job="kafka-exporter"}`,
  `kafka_topic_partition_under_replicated_partition`,
  `kafka_topic_partition_leader == -1`; `docker ps --filter name=edap-kafka`;
  `docker logs edap-kafka --tail 100`; `docker logs edap-kafka-exporter --tail 50`;
  check the three listeners (`PLAINTEXT:9092`, `EXTERNAL:29092`, `KIND:29093`).
- **Mitigate:** restart the broker/exporter as appropriate; if the exporter is
  healthy but reports 0, check broker reachability and listener config before
  touching the broker (a restart can interrupt live pipeline traffic).
- **Verify:** `kafka_brokers` = 1, `up{job="kafka-exporter"}` = 1, burn windows
  below threshold, no under-replicated/offline partitions.

## SLO-4: consumer-presence

- **Alert names:** `SLOConsumerPresenceFastBurn`, `SLOConsumerPresenceSlowBurn`
- **SLI:** expected consumer groups with ≥1 active member, out of **3**:
  `aggregator` (host Compose aggregator), `agent-k8s` (Python agent consumer),
  `executor` (action executor). `aggregator-k8s` is excluded (KEDA scales it to
  0 at idle); legacy `agent`/`eval-*` groups are excluded. A group with 0
  members, or a missing member series while the exporter is up, counts as down.
- **Objective:** 99.0% over 7d (budget 1% of time). Fast burn = error ratio
  >14.4% in 1h and 5m; slow = >6% in 6h and 30m.
- **Likely causes:** consumer pod/container down or crash-looping, a group
  rebalance/restart longer than a few minutes, agent consumer stuck before
  joining, executor deployment scaled down, KEDA/kind issues.
- **Diagnose:** `kafka_consumergroup_members{consumergroup=~"aggregator|agent-k8s|executor"}`,
  `kafka_consumergroup_lag` per group, `kubectl -n edap get pods`,
  `docker ps --filter name=edap-aggregator`, `docker logs edap-aggregator-1`,
  `kubectl -n edap logs deploy/edap-executor` / `deploy/edap-agent-consumer`.
- **Note:** `PlatformAgentExecutorConsumerDown` fires after 2m when
  `agent-k8s`/`executor` have 0 members **and** lag > 0; it is faster than this
  budget SLO (which also covers the host `aggregator`). Follow that runbook
  when it fires.
- **Mitigate:** restart the down consumer/group; check KEDA `ScaledObject`
  `edap-aggregator` and node capacity; check agent LLM/MCP connectivity if the
  consumer is alive but not joining.
- **Verify:** members ≥ 1 for all three groups, `ratio_5m` = 100%, burn windows
  below threshold.

## SLO-5: consumer-lag-freshness

- **Alert names:** `SLOConsumerLagFreshnessFastBurn`,
  `SLOConsumerLagFreshnessSlowBurn`
- **SLI:** total lag across `aggregator` + `agent-k8s` + `executor` ≤ 100
  (`kafka_consumergroup_lag`). `aggregator-k8s` and legacy/eval groups are
  excluded (KEDA scales `aggregator-k8s`; legacy `agent`/`agent-verify-cli`
  retain old offsets). If kafka-exporter is unscraped the SLI is absent.
- **Objective:** 99.0% over 7d (budget 1% of time). Fast burn = bad-time ratio
  >14.4% in 1h and 5m; slow = >6% in 6h and 30m. Because the burn is
  time-weighted, a short lag spike does not page unless it is large/sustained;
  the threshold rules below page much faster.
- **Likely causes:** agent stuck/slow (LLM/MCP latency, retries), executor
  backlog (approval queue, Postgres), aggregator stall, a producer burst, a
  consumer scaled down. Existing faster rules: `KubeKafkaConsumerLagFault`
  (`edap_consumer_lag{group="aggregator"} > 100` for 30s),
  `KafkaConsumerGroupLagHigh` (kind groups > 150 for 30s),
  `PlatformAggregatorStalled` (host lag > 20 and 0 processed in 2m).
- **Diagnose:** `sum by (consumergroup) (kafka_consumergroup_lag{consumergroup=~"aggregator|agent-k8s|executor"})`,
  `edap_consumer_lag{group="aggregator"}` by partition, per-topic/per-partition
  kafka-exporter lag; `kubectl -n edap get pods`; agent/executor logs:
  `{service="executor"} |~ "recorded|approved|failed"` (gateway/aggregator logs
  are in Loki; kind pod logs are not — use `kubectl logs`).
- **Mitigate:** unblock the stuck agent/dependency; check approvals; scale the
  kind aggregator via KEDA if lag is on `aggregator-k8s` (excluded) or the
  pipeline; `cmd/dlq-replay` is not a lag fix. Do not stop the host aggregator
  unless you accept `edap_consumer_lag` going stale.
- **Verify:** total lag ≤ 100, `ratio_5m` back to 100%, burn windows below
  threshold, `edap_consumer_lag` = 0 on all partitions.

## SLO-6: dependency-scrape-availability

- **Alert names:** `SLODependencyScrapeAvailabilityFastBurn`,
  `SLODependencyScrapeAvailabilitySlowBurn`
- **SLI:** expected scrape targets reporting `up`, out of **3**: host
  tool-service (`host.docker.internal:9104`), kind tool-service (`job="edap-tool-service"`),
  vLLM (`host.docker.internal:18080`). Fixed denominator 3: a down **or absent**
  target counts as unavailable. kafka-exporter and lag-exporter scrape health
  is owned by `KafkaExporterDown` / `PlatformLagExporterDown`, not this SLO.
- **Objective:** 99.5% over 7d (budget 0.5% of time). Fast burn = error ratio
  >7.2% in 1h and 5m (one target down ≈ 13+ minutes in the last hour); slow =
  >3% in 6h and 30m (≈ 33+ minutes in 6h with ≥3% in the last 30m).
- **Bootstrap note (important):** the 7d window currently holds only ~5h of
  scrape history (the kind Prometheus stored data starts 2026-12-18 14:24 UTC,
  with a gap overnight). In that history the vLLM target was `up=0` before
  09:52 UTC and briefly at 09:54–09:58 and 10:38, and the kind tool-service
  target first appeared at ~11:08. The 7d SLI was ~0.76 at 14:03 and **~0.79 at
  14:53** and the 7d budget is exhausted (`burn_7d` ≈ 41x) **while the
  5m/30m/1h windows are 100%** — no SLO alert is firing. This is a true reading
  of the available history, not a fabricated baseline; it recovers as the 7d
  window fills. Use the short-window SLIs/burn for current state.
- **Likely causes:** vLLM container not running/restarting (`edap-vllm`),
  tool-service pod down (kind) or host tool-service not running, scrape config
  or ServiceMonitor/target removed, Prometheus cannot reach `host.docker.internal:18080/9104`.
- **Diagnose:** `up{job="edap-tool-service"}`,
  `up{job="edap-go-services",instance=~"host.docker.internal:(9104|18080)"}`,
  `up{job="edap-go-services"}` targets in Prometheus `/targets`;
  `docker ps --filter name=edap-vllm` / `docker logs edap-vllm --tail 50`;
  `kubectl -n edap get pods | grep tool-service`,
  `kubectl -n edap get servicemonitor edap-tool-service -o yaml`;
  `kubectl -n monitoring get prometheus monitoring-kube-prometheus-prometheus -o yaml`
  for the scrape config.
- **Mitigate:** start/restart the dependency (`docker start edap-vllm`, redeploy
  the kind tool-service), fix the scrape target/ServiceMonitor, then confirm
  `up=1`. Do not add synthetic `up` values or silence the SLO.
- **Verify:** all 3 targets `up=1`, `ratio_5m`/`ratio_1h` = 100%.

---

## Alert catalog (12 alerts, group `edap-slo`)

| SLO | Fast burn (`critical`, for 2m) | Slow burn (`warning`, for 15m) |
|---|---|---|
| 1 `gateway-webhook-availability` | `SLOGatewayWebhookAvailabilityFastBurn` | `SLOGatewayWebhookAvailabilitySlowBurn` |
| 2 `aggregator-settle-health` | `SLOAggregatorSettleHealthFastBurn` | `SLOAggregatorSettleHealthSlowBurn` |
| 3 `kafka-broker-availability` | `SLOKafkaBrokerAvailabilityFastBurn` | `SLOKafkaBrokerAvailabilitySlowBurn` |
| 4 `consumer-presence` | `SLOConsumerPresenceFastBurn` | `SLOConsumerPresenceSlowBurn` |
| 5 `consumer-lag-freshness` | `SLOConsumerLagFreshnessFastBurn` | `SLOConsumerLagFreshnessSlowBurn` |
| 6 `dependency-scrape-availability` | `SLODependencyScrapeAvailabilityFastBurn` | `SLODependencyScrapeAvailabilitySlowBurn` |

Common labels: `slo="true"`, `slo_id`, `slo_window="7d"`, `slo_target`,
`slo_burn`, `component`, `team="platform"`, `severity`. Annotations: `summary`,
`description` (includes the SLI definition and links), `runbook` (this file,
anchored per SLO), `dashboard=http://127.0.0.1:13000/d/edap-slo`.

**Thresholds are deliberately not changed to silence pages.** If a threshold
is wrong, change it in `scripts/slo_build_rules.py`, regenerate with
`python scripts/slo_build_rules.py`, re-apply `alerts/slo-rules.yaml`, and
update `docs/slo.md` + this runbook in the same change.

## Verify rules/board after any change

```powershell
$env:NO_PROXY='127.0.0.1,localhost'
python scripts/slo_build_rules.py --check
python scripts/slo_verify.py --out eval/results/slo-rules-verify.json
python scripts/slo_verify_board.py --out eval/results/slo-board-verify.json
# local drill (writes a DLQ poison burst and a KafkaExporterDown stop/start):
python scripts/paging_drill.py --mode all --wait-resolved
```

## Related

- `docs/slo.md` — objectives, SLI definitions, measurement windows, what is NOT measured, evidence.
- `runbooks/operations/paging.md` — alert sink + paging route operations and response steps.
- `runbooks/operations/paging-drill.md` — reproducible drill procedure.
- `runbooks/operations/platform-*.md` — the faster platform alerts (DLQ, lag-exporter, consumers, gateway 5xx).
- `alerts/slo-rules.yaml`, `scripts/slo_build_rules.py`, `scripts/slo_verify.py`, `scripts/slo_verify_board.py`.
- `deploy/grafana/dashboards/edap-slo.json` (board), `docs/logs.md` (Loki).
