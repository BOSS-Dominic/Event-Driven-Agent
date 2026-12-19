# Platform Alert: PlatformLagExporterDown

**Rule:** `alerts/platform-rules.yaml` group `platform-self` -> `PlatformLagExporterDown`
(`for: 1m`, `severity: warning`, `component: lag-exporter`).

```promql
(up{job="edap-go-services",instance="host.docker.internal:9103"} == 0)
or
(up{job="edap-lag-exporter"} == 0)
```

## What it means

The lag-exporter scrape target is down for 1 minute. `edap_consumer_lag` is
produced by a **separate, stateless process** from the aggregator (Compose
`lag-exporter` on `:9103`, `GROUP_ID=aggregator`; plus the kind
`edap-lag-exporter` scraped via a ServiceMonitor) so lag stays observable when
the aggregator itself is down. This alert watches the exporter, not the
consumer.

While it is down:

- `edap_consumer_lag{group="aggregator"}` is stale/absent; after Prometheus's
  5-minute staleness window the series disappears.
- `KubeKafkaConsumerLagFault` (lag > 100/30s) and `PlatformAggregatorStalled`
  (lag > 20 + no processing) are **blind** for the host group.
- The host aggregator, gateway and agent keep working; only the lag signal is
  missing. (The kind target is separate and may still be up; the alert does not
  imply both are down.)

The two branches distinguish host (`job="edap-go-services"`, static target
`host.docker.internal:9103`) and kind (`job="edap-lag-exporter"`, ServiceMonitor
target). A *disappeared* kind target (helm uninstall) produces no `up` series
and is not matched by `== 0`; the kind deployment is expected to stay installed.
A missing static host target always leaves `up == 0` because the target remains
in the scrape config.

## Diagnosis

1. Confirm which target is down:

   ```powershell
   $env:NO_PROXY='127.0.0.1,localhost'
   curl.exe -s --get "http://127.0.0.1:19090/api/v1/query" --data-urlencode 'query=up{job="edap-go-services",instance="host.docker.internal:9103"} or up{job="edap-lag-exporter"}'
   curl.exe -s "http://127.0.0.1:19090/api/v1/alerts" | Select-String 'PlatformLagExporterDown'
   ```

2. **Host target down:** check the container directly:

   ```powershell
   docker ps -a --filter name=edap-lag-exporter
   docker logs edap-lag-exporter-1 --since 15m --tail 50
   curl.exe -s http://127.0.0.1:9103/metrics | Select-String 'edap_consumer_lag|lag_poll'
   ```

   Typical causes: container stopped/crashed, Kafka unreachable from the
   container (`KAFKA_BOOTSTRAP=kafka:9092`), or the process wedged. The exporter
   logs lag-poll errors (`edap_aggregator_lag_poll_errors_total`) when Kafka
   metadata/offset queries fail.

3. **Kind target down:** check the kind deployment/pod:

   ```powershell
   kubectl -n edap get deploy,pods -l app.kubernetes.io/component=lag-exporter
   kubectl -n edap logs deploy/edap-lag-exporter --tail=50
   kubectl -n edap describe pod -l app.kubernetes.io/component=lag-exporter
   ```

   It connects to `host.docker.internal:29093` (Kafka `KIND` listener); check
   the broker is up and 29093 is reachable from the node/pod.

4. Rule out a Prometheus scrape-path problem (a healthy exporter that is not
   scraped): Prometheus → Targets page or API
   `curl.exe -s http://127.0.0.1:19090/api/v1/targets?state=active`; look for
   `edap-go-services` instance `host.docker.internal:9103` and job
   `edap-lag-exporter`. Check `lastError` in the target entry.

5. Meanwhile assess the consumer without the exporter: use Kafka directly so
   the blind spot does not hide a real backlog:

   ```powershell
   docker exec edap-kafka /opt/kafka/bin/kafka-consumer-groups.sh `
     --bootstrap-server kafka:9092 --describe --group aggregator
   ```

   Also `docker ps` for `edap-aggregator` and the aggregator's own metrics
   (`:9102`) to confirm it is processing.

## Response

- **Host exporter:** start it (`docker compose -f deploy/compose.yml up -d
  lag-exporter` or `docker start edap-lag-exporter-1`) after checking logs. It
  is stateless; restarting it does not affect the aggregator, gateway or Kafka.
  If it cannot reach `kafka:9092`, fix the broker/network first — restarting the
  exporter will not help.
- **Kind exporter:** restart the deployment/pod after checking its logs and the
  Kafka `KIND` listener (`host.docker.internal:29093`); if the node cannot reach
  the host, check Docker Desktop networking and the Compose port mapping.
- **Do not restart the aggregator or Kafka to "fix" the lag exporter** unless
  the underlying broker/consumer is actually unhealthy.
- If the exporter cannot be restored quickly, watch `kafka-consumer-groups.sh`
  manually; the lag alerts are blind until `up == 1` and metrics resume.

## Evidence to capture

- Which target (`instance`/`job`) was `up=0`; before/after `up` values.
- Exporter logs/exit state; Kafka connectivity; kind pod events if applicable.
- `kafka-consumer-groups.sh --describe --group aggregator` while blind, showing
  whether a real backlog existed.
- Recovery: `up=1`, `edap_consumer_lag` series present, alert resolved;
  confirm no separate consumer-lag alert fired while blind.

## Verification / resolution

The alert resolves when both target expressions are no longer `== 0` for a full
evaluation (`for: 1m`) — normally ~30–60s after the exporter is back and
scraped. Confirm:

```powershell
curl.exe -s --get "http://127.0.0.1:19090/api/v1/query" --data-urlencode 'query=up{job="edap-go-services",instance="host.docker.internal:9103"} or up{job="edap-lag-exporter"}'
curl.exe -s --get "http://127.0.0.1:19090/api/v1/query" --data-urlencode 'query=edap_consumer_lag{group="aggregator",topic="raw_events"}'
```

and the alert no longer appears in `/api/v1/alerts` / Alertmanager.

## Drill (live, 2026-12-19)

`scripts/k6_platform_drill.py --mode lag-exporter-down` stops **only**
`edap-lag-exporter-1` for ~90s, waits for `PlatformLagExporterDown` to fire,
then starts it again and waits for the target and alert to recover. The
aggregator, gateway, broker and agent kept running; only the host lag series
went stale. The kind lag-exporter target stayed `up=1` throughout.

Measured on 2026-12-19:

- `docker stop edap-lag-exporter-1` at **12:05:26Z** (exit 0); container
  `Exited (0)`; host target `up` 1 -> **0**; kind target `up` stayed **1**.
- Alert `pending` at **12:05:37Z** (`activeAt 12:05:36.325Z`), **firing at
  12:06:38Z** (value 0); Alertmanager active, `receivers: [{"name":"null"}]`.
- `docker start edap-lag-exporter-1` at **12:06:39Z**; host target `up=1` again
  by 12:06:48Z; alert **resolved at 12:06:53Z** (Prometheus none, Alertmanager
  active 0); container `Up`.
- No other alert fired; the aggregator/lag were unaffected apart from the
  stale `edap_consumer_lag` series during the window.

Full timestamps, `up` values, firing `activeAt`/value, Alertmanager payload and
resolve history are in `eval/results/k6-alert-drills.json` / `.md`. The first
Tier 3 drill (`KafkaExporterDown`, different exporter) used the same stop/start
pattern and is recorded in `docs/tier3.md`.

## Related

- `runbooks/kafka/consumer-lag.md`
- `runbooks/operations/platform-aggregator-stalled.md`
- `runbooks/operations/platform-agent-executor-consumer-down.md`
- `alerts/tier3-kafka-runtime.yaml` (`KafkaConsumerGroupLagHigh`,
  `KafkaExporterDown`)
- `docs/tier3.md` — separate lag-exporter design decision.
