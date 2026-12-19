# loadtest — bounded Alertmanager-v4 webhook load for the EDAP gateway

`gateway_load.js` is a real k6 scenario for the Compose gateway
(`POST http://127.0.0.1:18000/webhook`). It sends realistic Alertmanager v4
webhook payloads at a controlled constant-arrival rate and is deliberately
bounded: by default **300 events in 30 s at 10 req/s** across 6 fingerprints
(240 unique + 60 intentional redeliveries), which produces at most one incident
per fingerprint/window. It does not try to find the breaking point.

The recommended way to run it is the orchestrator, which snapshots the stack,
runs k6, waits for the aggregator and agent/executor to settle, attributes every
record via Kafka offsets + Redis + Postgres, and writes a report:

```powershell
$env:NO_PROXY='127.0.0.1,localhost'
# from the repo root; installs are under logs/k6 (see docs/loadtest.md)
.venv\Scripts\python.exe scripts\k6_loadtest.py --hold-kind-idle
```

`--hold-kind-idle` pauses the parallel kind KEDA ScaledObject for the load
window and resets the idle `aggregator-k8s` group to latest afterwards, so the
kind aggregator does not emit a second copy of the same deterministic
incidents/actions (the documented dual-aggregator property). It is reversible
and restored at the end of the run; omit it to measure the dual-aggregator
case. See [docs/loadtest.md](../docs/loadtest.md) for the measured results,
method and gaps.

## Direct k6 run

```powershell
$env:NO_PROXY='127.0.0.1,localhost'
logs\k6\bin\k6.exe run loadtest\gateway_load.js
```

Without the wrapper, the environment variables below can be set; with the
wrapper they are computed and passed for you. `RUN_ID` is also the dedicated
fingerprint prefix (`run=<RUN_ID>` label on every alert) and must not be reused
within the same aggregation window if you want fresh incidents.

| Variable | Default | Meaning |
|---|---|---|
| `GATEWAY_URL` | `http://127.0.0.1:18000` | gateway base URL |
| `WEBHOOK_PATH` | `/webhook` | webhook path |
| `RUN_ID` | `k6-<unix-ms>` | run id; `run` label + fingerprint prefix |
| `UNIQUE_FINGERPRINTS` | `6` | number of distinct alert fingerprints (one incident each per 5-min window) |
| `EVENTS_PER_FINGERPRINT` | `40` | distinct `startsAt` values per fingerprint (unique event_ids) |
| `DUPLICATES` | `60` | byte-identical redeliveries of earlier events (must be <= unique events) |
| `DURATION_SECONDS` | `30` | k6 scenario duration |
| `RATE` | `round(total / duration)` | requests/s; `RATE * DURATION_SECONDS` must be >= total events |
| `WINDOW_BASE_MS` | current 5-min boundary | all `startsAt` = base + `seq` ms, keeping a fingerprint in one window |
| `REQUEST_TIMEOUT` | `5s` | per-request timeout |

Metric names in the k6 summary: `events_offered`, `events_sent`,
`events_accepted`, `events_ignored`, `events_network_errors`,
`duplicate_deliveries_planned`, `gateway_2xx`, `gateway_503`, `gateway_4xx`,
`gateway_other`, `webhook_latency_ms`, plus the built-in `http_reqs`,
`http_req_duration`, `http_req_failed`, `iterations`, `checks`.

Thresholds: `http_req_failed rate<0.01`, `http_req_duration p(95)<500ms`,
`p(99)<1000ms`, `checks rate>0.99`. The wrapper treats k6 exit code 0 or 99 as
"run completed" and reports the numbers; any other exit is an issue.

## Requirements

- k6 v1.8.3 installed at `logs/k6/bin/k6.exe` (see `docs/loadtest.md` for the
  `go install` command; `--k6-bin`/`K6_BIN` overrides).
- Live Compose stack (gateway :18000, aggregator :9102, lag-exporter :9103,
  kafka-exporter :9308, Kafka container `edap-kafka`, Redis `edap-redis`,
  Postgres `edap-postgres`) and kind `edap` (agent consumer, executor; KEDA for
  `--hold-kind-idle`).
- `kubectl` on PATH for the executor port-forward, kind replica sampling and
  agent log capture; `--skip-kind` degrades gracefully (no hold, no executor
  metric, no agent log; Postgres still used for actions).
- Prometheus (:19090) / Alertmanager (:19093) port-forwards are only needed for
  the summary's alert snapshot; the wrapper starts them if absent.

## Files

- `gateway_load.js` — the k6 scenario.
- `../scripts/k6_loadtest.py` — orchestrator, attribution and report writer.
- `../scripts/k6_platform_drill.py` — platform alert drills (DLQ poison,
  lag-exporter stop/start).
- `../eval/results/k6-loadtest-*.{json,md}` — reports.
- `../docs/loadtest.md` — full report and method.
