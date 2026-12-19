# Demo script — 90 seconds and extended (5 minutes)

All components below were verified live on 2026-12-18–19. The script assumes the
local stack is running (kind `aiops` + monitoring + `edap` release + KEDA,
Compose Kafka/Redis/gateway/aggregator/Postgres/kafka-exporter, host
tool-service/MCP/fault-http, vLLM on `:18080`, Prometheus port-forward `19090`,
Grafana `13000`).

```powershell
# if the stack was restarted (from the repo root)
docker desktop start
docker compose -f deploy/compose.yml up -d
kubectl -n monitoring port-forward svc/monitoring-kube-prometheus-prometheus 19090:9090
kubectl -n monitoring port-forward svc/monitoring-grafana 13000:80
# host services (separate terminals):
$env:PROMETHEUS_URL='http://127.0.0.1:19090'; $env:TOOL_API_KEY=<from .env>; .\bin\tool-service.exe
$env:NO_PROXY='127.0.0.1,localhost'; .\.venv\Scripts\python.exe -m edap.mcp_server
$env:NO_PROXY='127.0.0.1,19066,18080'; .\.venv\Scripts\python.exe -m edap.api
```

Grafana login: `admin` / `aiops`. Boards: `EDAP - Event Pipeline`, `Kafka &
Consumer Lag`, `HTTP 5xx & API Health`, `vLLM Serving`, `Kafka Runtime (Tier 3)`,
and `EDAP - Tracing` (Tempo; [otel.md](otel.md)).

## Automated 90-second terminal run (tested)

The terminal part is scripted and was run end-to-end on 2026-12-19 11:55 UTC:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\demo_90s.ps1
```

It checks/starts the FastAPI service, applies `faults/01-pending-cpu.yaml`, waits
for `KubePodPendingFault` to fire, fetches the newest `pod_pending` incident from
Kafka (`scripts/latest_incident.py`), calls `POST /diagnose` (body
`{"incident": <incident>}`) and prints status/root cause/evidence/actions, then
cleans up. Observed run: **diagnosed in 10.1 s, severity P2, 8 evidence items,
2 approval-required actions**; the root cause was the 100-core CPU request vs
24-core allocatable nodes, citing `k8s_describe`, `k8s_events`,
`query_metrics` and the pod-pending runbook. The run output is in
`logs/demo_90s.log` (gitignored).

For the 90-second video: open the Grafana boards, run the script, narrate; no
screen recorder is installed in this environment (no OBS/ffmpeg found), so the
recording itself is a manual capture step. The script and `docs/demo.md` are the
repeatable source of truth for it.

## 90-second path

| Time | Action | What to show |
|---|---|---|
| 0–10 s | Open Grafana **Event Pipeline** and **Kafka Runtime (Tier 3)**. | Real metrics: gateway/aggregator rates, incidents, consumer lag, brokers=1, topics=162, consumer groups. |
| 10–25 s | In a terminal: `kubectl apply -f faults/02-pending-selector.yaml`. | A real unschedulable pod; after a few seconds `KubePodPendingFault` fires (Prometheus → Alertmanager), the gateway accepts the raw event and the aggregator emits an incident. Check `kafka-consumer-groups`/Grafana or Prometheus alerts: `curl.exe http://127.0.0.1:19090/api/v1/alerts`. |
| 25–45 s | Run `scripts/demo_90s.ps1` (or call the API manually: start `.\.venv\Scripts\python.exe -m edap.api`, then `POST http://127.0.0.1:18066/diagnose` with body `{"incident": <incident JSON from Kafka/example>}`). | Live incident fetched from Kafka; structured `Diagnosis`: root cause, evidence list, runbook citation, severity, proposed actions with `requires_approval=true`; tested ~10 s, 8 evidence items. |
| 45–65 s | Show the RAG effect on the same incident: restart the API/agent with `AGENT_RAG_ENABLED=false` (or compare `docs/eval-results.md`): no runbook citation and lower evidence/tool coverage. | `docs/eval-results.md`: RAG-on 100% root-cause and 100% citation vs RAG-off 95.8%/97.9% and 0% citation; 81.2% vs 0% tool exact. |
| 65–80 s | Open **Kafka Runtime** board and show the KEDA scale-up spike from the 11:09 UTC drill; or re-run `.\scripts\tier3-lag-drill.ps1` (~1 min). | 600 events → 0→3 replicas at t+11 s → lag 0 → back to 0 replicas at t+39 s; HPA events; per-partition lag. |
| 80–90 s | Close on **Event Pipeline** + `docs/eval-results.md` summary. | 8 fault classes / 16 scenarios, 192 tasks, 2,379 LLM calls, aggregation −66% calls, 5 Grafana boards, 4/4 negatives. |

Cleanup the fault: `kubectl delete -f faults/02-pending-selector.yaml`.

## Extended 5-minute path

1. **Real fault → incident** (`pending-01` or `pending-02`): apply the manifest;
   watch the alert; consume the latest incident from Kafka with
   `docker compose -f deploy/compose.yml exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic incidents --from-beginning ...`
   or use `scripts/examples/incident-pod-pending.json` for the API call.
2. **Agent diagnosis** with RAG on, then RAG off: show `evidence`, citations,
   `severity`, `suggested_actions`, `requires_approval`.
3. **Executor approval + audit** (host binary against Compose Postgres; see
   [executor.md](executor.md)):
   ```powershell
   $env:KAFKA_BOOTSTRAP='localhost:29092'; $env:ACTIONS_TOPIC='actions'
   $env:GROUP_ID='executor'; $env:POSTGRES_DSN='postgres://edap:edap@localhost:5433/edap?sslmode=disable'
   $env:HTTP_ADDR=':18070'; $env:METRICS_ADDR=':9106'; .\bin\executor.exe
   ```
   Approve an action: `curl.exe -X POST http://127.0.0.1:18070/actions/<action_id>/approve -H 'Content-Type: application/json' --data '{\"approver\":\"demo-operator\",\"note\":\"demo\"}'`;
   show `GET /audit` rows and that a duplicate delivery is ignored (one execution).
4. **KEDA + Kafka runtime**: `.\scripts\tier3-lag-drill.ps1` (0→3→0);
   `.\scripts\tier3-alert-drill.ps1 -Mode exporter-down` (KafkaExporterDown
   fires in Prometheus + Alertmanager, resolves when restarted);
   `-Mode lag -Count 20000` (KafkaConsumerGroupLagHigh fires; first 4000-event
   run only reached pending — documented honestly in [tier3.md](tier3.md)).
5. **TTFT**: open the vLLM board and show the two TTFT load spikes; optionally
   `.\.venv\Scripts\python.exe scripts\vllm_load.py --concurrency 64 --prompt-chars 300 --max-tokens 128 --duration 30`
   (`VLLMTTFTDegradation` fires with P95 ~2.4 s).
6. **Capacity planning**: `.\.venv\Scripts\python.exe -m eval.capacity_plan`
   (KV-bound 3 replicas vs throughput-only 1; [capacity-plan.md](capacity-plan.md)).
7. **Evaluation**: `python -m eval.score` (or `docs/eval-results.md`): 192 tasks;
   RAG-on 100%, RAG-off 95.8%/97.9%; citation 100% vs 0%; aggregation −66%.
8. **Tracing**: open `EDAP - Tracing` (or Tempo Explore with
   `{resource.service.name=~"edap-.*"}`); show the verified trace
   `0e1c36755061a972c04144d9e744f8e0` — 17 spans across `edap-gateway`,
   `edap-aggregator`, `edap-consumer` (+9 tool spans) and `edap-executor`,
   parented across three Kafka hops carrying W3C `traceparent` headers
   ([otel.md](otel.md)).

## Verified components and evidence

- Real chain: kind faults → Prometheus rules → Alertmanager → Go gateway →
  `raw_events` → aggregator (Redis idempotency/window) → `incidents` →
  Python agent (MCP + gRPC + RAG) → `actions` → Go executor → Postgres audit.
- 8 fault classes / 16 scenarios: [fault-matrix.md](fault-matrix.md).
- 192-task evaluation: [eval-results.md](eval-results.md).
- vLLM/TTFT: [vllm-ttft.md](vllm-ttft.md); executor:
  [executor.md](executor.md); Tier 3: [tier3.md](tier3.md); Grafana:
  [grafana.md](grafana.md); tracing: [otel.md](otel.md); reliability:
  [reliability.md](reliability.md); k6: [loadtest.md](loadtest.md).

## Honest caveats for the demo

- The stack is a single-node local lab: single Kafka broker (RF=1), Redis,
  Postgres, vLLM on one GPU. High availability is not claimed.
- Executor execution is **simulated only**; no Kubernetes writes. No API auth
  beyond local-only assumptions.
- The 90-second path uses a captured real incident JSON for the API call; the
  live alert/incident chain is shown separately in the first step. Capture
  another live incident from `incidents` if you want the API call to use the
  current one.
- Tier 3 platform alerts (`KafkaExporterDown`, `KafkaConsumerGroupLagHigh`) route
  to Alertmanager's `null` receiver by design; they do not create incidents.
- RAG in the kind cluster is intentionally empty (`AGENT_RAG_ENABLED=false`);
  the host MCP server has the full Chroma/RAG index.
