# HTTP 5xx Fault Service Acceptance — 2026-12-18

The HTTP 5xx scenario uses a real fault-injection service (`cmd/fault-http`,
`internal/faulthttp`) and a real load generator, not synthetic metric writes.

## Service

`fault-http` exposes on `:9105`:

| Route | Behaviour |
|---|---|
| `GET /api` | gateway route; calls `/backend` |
| `GET /backend` | upstream; `ok`→200, `timeout`→sleeps 1.5s then 200, `retry_storm`→500 |
| `POST /admin/mode?mode=ok\|timeout\|retry_storm` | switch mode at runtime (JSON body also accepted) |
| `GET /metrics` | `edap_http_requests_total{route,code}`, `edap_http_request_duration_seconds{route}`, `edap_http_upstream_retries_total{route}` |

Mode semantics on `/api`:

- `ok`: one upstream attempt, 500ms timeout.
- `timeout`: one upstream attempt with a 250ms per-attempt timeout; the backend
  sleeps 1.5s, so the gateway returns 504. No retries.
- `retry_storm`: four upstream attempts (initial + 3 retries), no backoff; the
  backend returns 500 immediately, so the gateway returns 500 and amplifies
  backend load (4 backend hits per client request).

Run it from Compose (`docker compose -f deploy/compose.yml up -d fault-http`)
or from the host (`go run ./cmd/fault-http`). Prometheus scrapes
`host.docker.internal:9105` through the `edap-go-services` job; the Helm values
file includes the target.

## Load results (real host-run service, 2026-12-18)

`python scripts/http_load.py --rate 10 --duration ...`:

| Mode | Requests | Status counts | Notes |
|---|---:|---|---|
| `ok` | 52 | 200×52 | baseline, ~9.87 rps |
| `timeout` | 80 | 504×80 | ~9.79 rps; backend sees client cancels (499); `edap_http_upstream_retries_total` unchanged |
| `retry_storm` | 80 | 500×80 | ~9.79 rps; backend 320 requests, retries 240 (3/request) |
| `retry_storm` (alert run) | 643 | 500×643 | ~9.84 rps over 65s |

At the end of the first three runs the service exported:

```text
edap_http_requests_total{code="200",route="/api"} 52
edap_http_requests_total{code="200",route="/backend"} 52
edap_http_requests_total{code="499",route="/backend"} 80
edap_http_requests_total{code="500",route="/api"} 80
edap_http_requests_total{code="500",route="/backend"} 320
edap_http_requests_total{code="504",route="/api"} 80
edap_http_upstream_retries_total{route="/api"} 240
```

## Alert and end-to-end chain

`KubeHTTP5xxFault` (`alerts/k8s-fault-rules.yaml`) fires when the `/api` 5xx
ratio over 1m is above 20% **and** the 5xx rate is above 0.1/s, for 10s. During
the 65s retry-storm load:

- Prometheus reported the alert firing with value `1e+00` (100% 5xx);
- measured 5xx rate was ~5.24/s and retry rate ~15.73/s;
- Alertmanager delivered it to the gateway; the gateway accepted a real
  `http_5xx` event (`alertname=KubeHTTP5xxFault`);
- the incidents topic contained an `http_5xx` incident.

The timeout mode produces 504s with **zero** upstream retries; the retry-storm
mode produces 500s with **3 retries per request** and 4× backend requests. That
is the evidence the agent uses to distinguish the two variants, not just the
5xx rate.

## Notes / limits

- The alert rule was initially added while the service was already being
  tested; the Prometheus rule file took about a minute to appear in
  `/api/v1/rules`. Confirm the rule before interpreting a missing alert.
- `KubeHTTP5xxFault` is in the Alertmanager webhook route matcher; the
  aggregator maps it to `http_5xx`.
- The small static load generator is `scripts/http_load.py`; the Tier 2 k6 load
  test is separate and still to be added.
- Only the host-run binary was exercised in this acceptance round; the Compose
  build entry exists and should be smoke-tested before the full scenario run.
