# Platform Alert: PlatformAgentExecutorConsumerDown

**Rule:** `alerts/platform-rules.yaml` group `platform-self` -> `PlatformAgentExecutorConsumerDown`
(`for: 2m`, `severity: warning`, `component: consumers`).

```promql
(
  kafka_consumergroup_members{consumergroup=~"agent-k8s|executor"} == 0
)
and on(consumergroup)
(
  sum by (consumergroup) (kafka_consumergroup_lag{consumergroup=~"agent-k8s|executor"}) > 0
)
```

## What it means

A downstream consumer group has **zero active members** while a backlog is
waiting, held for 2 minutes:

- `agent-k8s` — the Python agent consumer in kind (incidents -> LLM/MCP ->
  actions). It is the only live agent consumer group.
- `executor` — the Go action executor in kind (actions -> Postgres state +
  audit; `EXECUTOR_AUTO_APPROVE=false`, so actions wait in `pending_approval`).

Either the pod is down/crash-looping/restarting, or the consumer process is
alive but has left the group (e.g. stuck/rebalance). Lag is the amount waiting
(`incidents` for agent-k8s, `actions` for executor).

Why this is not a duplicate:

- `KafkaConsumerGroupLagHigh` (Tier 3) fires on lag > 150 for 30s for
  `aggregator-k8s|agent-k8s|executor`, regardless of membership. This alert is
  about **membership**: it fires as soon as lag > 0 and members == 0 (for 2m),
  catching a consumer outage before the backlog reaches 150.
- `aggregator-k8s` is deliberately excluded: KEDA scales the kind aggregator to
  zero at idle, so `members == 0` with lag 0 is normal; if lag > 0 KEDA
  activates it, and persistent lag is covered by `KafkaConsumerGroupLagHigh`.
- `KubeKafkaConsumerLagFault` covers the host `aggregator` group via
  `edap_consumer_lag`; not these groups.

`agent-k8s` is configured with `AGENT_AUTO_OFFSET_RESET=latest`; a new group
with no committed offsets starts at latest. If the group is recreated, its lag
semantics may reset; check `kafka-consumer-groups.sh --describe`.

## Diagnosis

1. Confirm group membership and lag per group/topic/partition:

   ```powershell
   $env:NO_PROXY='127.0.0.1,localhost'
   curl.exe -s --get "http://127.0.0.1:19090/api/v1/query" --data-urlencode 'query=kafka_consumergroup_members{consumergroup=~"agent-k8s|executor"}'
   curl.exe -s --get "http://127.0.0.1:19090/api/v1/query" --data-urlencode 'query=sum by (consumergroup) (kafka_consumergroup_lag{consumergroup=~"agent-k8s|executor"})'
   curl.exe -s "http://127.0.0.1:19090/api/v1/alerts" | Select-String 'PlatformAgentExecutorConsumerDown'
   ```

   Or from Kafka directly:

   ```powershell
   docker exec edap-kafka /opt/kafka/bin/kafka-consumer-groups.sh `
     --bootstrap-server kafka:9092 --describe --group agent-k8s
   docker exec edap-kafka /opt/kafka/bin/kafka-consumer-groups.sh `
     --bootstrap-server kafka:9092 --describe --group executor
   ```

   No `CONSUMER-ID`/`HOST` in the rows = no live members.

2. Check the pods and their logs/restarts:

   ```powershell
   kubectl -n edap get deploy,pods -l app.kubernetes.io/component=agent-consumer
   kubectl -n edap get deploy,pods -l app.kubernetes.io/component=executor
   kubectl -n edap logs deploy/edap-agent-consumer --tail=80
   kubectl -n edap logs deploy/edap-executor --tail=80
   kubectl -n edap describe pod -l app.kubernetes.io/component=agent-consumer
   kubectl -n edap describe pod -l app.kubernetes.io/component=executor
   ```

   - **agent-consumer:** startup connects to MCP (`http://edap-mcp:18065/mcp`)
     and does not retry during startup, so a MCP-not-ready race shows as
     restart/`agent failed for ... re-seeking` lines. While an incident is
     failing it re-seeks every `AGENT_RETRY_DELAY_SECONDS` (2s) and never
     commits — the member usually stays 1 (it is alive but stuck), which this
     membership alert will not catch; use lag/`PlatformAgentExecutorConsumerDown`
     only for members==0, and watch `KafkaConsumerGroupLagHigh` for the stuck
     case. Check LLM connectivity (`LLM_BASE_URL`, API key present in
     `edap-secrets` — never print it) and MCP pod readiness.
   - **executor:** check Postgres connectivity
     (`postgres://edap:edap@host.docker.internal:5433/edap` from the chart),
     migrations at startup, and `kubectl -n edap logs deploy/edap-executor`.
     `EXECUTOR_AUTO_APPROVE=false` means actions wait in `pending_approval` by
     design; a full `actions` backlog with a healthy executor is not this alert
     (members would be 1).

3. Check the upstream topics and other groups during the outage:
   `kafka_consumergroup_lag` for `aggregator`/`aggregator-k8s`,
   `incidents`/`actions` topic offsets, and whether the gateway/aggregator are
   still producing. A consumer outage does not stop incident production; lag
   grows until the consumer returns.

4. Check cluster-level causes: node pressure/evictions
   (`kubectl -n edap get events --sort-by=.lastTimestamp | Select-Object -Last 20`),
   OOMKilled/restarts (`kubectl -n edap get pods` RESTARTS), image pull issues,
   and KEDA (for aggregator only).

## Response

- **Restart the affected deployment/pod** once the cause is understood
  (`kubectl -n edap rollout restart deploy/edap-agent-consumer` or
  `deploy/edap-executor`); a single pod restart is bounded. Agent/executor
  processing is at-least-once with deterministic `action_id` and executor
  idempotency (`edap_executor_duplicates_total`), so redelivery is safe.
- **Agent failures (LLM/MCP):** restore MCP/LLM connectivity first; restarting
  the consumer while the dependency is down just repeats the failing startup.
  Never print `.env`/Secret values when checking configuration; check presence
  only (`kubectl -n edap get secret edap-secrets -o jsonpath='{range .data}{end}'`
  or key names, not values).
- **Executor/Postgres:** if Postgres is down/unreachable, fix Postgres first
  (Compose `edap-postgres`), verify migrations, then restart the executor. Do
  not drop action rows or delete audit rows; pending actions are reviewed via
  the approval API (`:18070` port-forward) / `GET /actions`.
- **Do not reset consumer-group offsets** to clear lag; that would skip
  incidents/actions. Let the consumer drain; confirm no duplicate executions
  (`edap_executor_duplicates_total` only counts redeliveries, which are safe).
- If the backlog is large, consider whether the agent's LLM cost/throughput
  needs a cap (the agent diagnoses each incident in `agent-k8s`; duplicates from
  two aggregators are prevented by the aggregator group/prefix separation, but
  a backlog can mean many LLM calls).

## Evidence to capture

- `kafka_consumergroup_members` and lag per group/partition before/during/after;
  `kafka-consumer-groups.sh --describe` output showing no members / offsets.
- Pod status, restart counts, events, log excerpts (LLM/MCP/Postgres errors).
- Upstream production during the outage (incidents/actions topic offsets).
- Recovery: pod Ready, members 1, lag 0, alert resolved; any duplicate action
  deliveries (`edap_executor_duplicates_total`, `duplicate_delivery` audit rows).

## Verification / resolution

The alert resolves when both groups have at least one member, or their lag
drops to 0, for the 2-minute `for:` window. Confirm `members >= 1` for
`agent-k8s` and `executor`, `lag == 0` for both, and alert cleared in Prometheus
and Alertmanager.

## Trigger status

**Loaded-only in Tier 2.** Triggering means scaling down/crashing the live agent
consumer or executor while incidents/actions are pending; not exercised to avoid
stopping the live agent pipeline. The rule evaluates `health=ok`,
`state=inactive`. A safer future drill: temporarily scale `edap-agent-consumer`
to 0 for ~3 minutes while a small number of incidents are pending (below the
Tier 3 150-lag alert), confirm this alert fires, then scale back to 1 and watch
lag drain.

## Related

- `alerts/tier3-kafka-runtime.yaml` (`KafkaConsumerGroupLagHigh` — lag > 150 for
  these same groups)
- `runbooks/kafka/consumer-lag.md`
- `runbooks/operations/platform-aggregator-stalled.md`
- `runbooks/operations/platform-lag-exporter-down.md`
- `docs/executor.md`, `docs/agent-progress.md` — agent/executor behaviour.
