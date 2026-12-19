# HTTP 5xx Runbook

## Symptoms and alerts

The edge service returns a high rate of 5xx responses. The alert
`KubeHTTP5xxFault` fires when the 5xx ratio over the window exceeds the
configured threshold. The fault-injection HTTP service and its gateway expose:

| Metric | Meaning |
|---|---|
| `edap_http_requests_total{route,code}` | request counter by route and status code |
| `edap_http_request_duration_seconds_bucket{route}` | latency histogram |
| `edap_http_upstream_retries_total{route}` | upstream retries attempted by the gateway |

**Distinguishing checks first (required).** Before attributing the fault to a
pod or namespace, query:

1. `sum by (code) (rate(edap_http_requests_total[1m]))` — is the 5xx dominated by
   `504` (backend timeout -> Variant A) or `500` (fast backend failure -> likely
   Variant B)?
2. `sum by (route) (rate(edap_http_upstream_retries_total[1m]))` — an elevated
   retry rate is the distinguishing signal for Variant B (retry storm); a
   near-zero retry rate with 504s points to Variant A.

The fault-injection HTTP service is a **host-run Compose service**
(`host.docker.internal:9105`, `job="edap-go-services"`), not a Kubernetes
application pod. Do not spend the step budget searching `faults` or other
namespaces for it; confirm the route/code/retry metrics instead.

## Variant A: backend timeout

The upstream backend is slow or stalled, so the gateway's per-attempt timeout
expires and requests fail with 5xx (often 504). The error rate rises while the
retry counter stays near the baseline, because each request waits for the
timeout rather than retrying aggressively. Latency buckets shift high before
the errors appear.

### Diagnosis steps

1. `query_metrics('sum(rate(edap_http_requests_total[1m]))')` and
   `query_metrics('sum by (code) (rate(edap_http_requests_total[1m]))')` —
   confirm the 5xx share and whether it is 500/502/503/504.
2. `query_metrics('histogram_quantile(0.95, sum by (le, route) (rate(edap_http_request_duration_seconds_bucket[5m])))')`
   — confirm the latency shift.
3. `query_metrics('sum by (route) (rate(edap_http_upstream_retries_total[1m]))')`
   — check whether retries are elevated.
4. `k8s_logs` for the gateway/backend or `docker logs` for the fault-injection
   service; look for `timeout`, `context deadline exceeded`, or upstream errors.
5. `search_runbook("HTTP 5xx backend timeout upstream latency 504")`.

### Resolution

Reduce upstream load, fix the slow dependency, roll back the last change, or
raise the timeout only after checking the upstream can handle it. All changes
require human approval.

## Variant B: gateway retry storm

The backend fails quickly (for example 500), and the gateway retries each
request several times. Error rate and request volume both rise; the retry
counter is clearly elevated and can amplify load on the failing backend. This is
dangerous because retries make the incident worse.

### Diagnosis steps

1. `query_metrics('sum by (route) (rate(edap_http_upstream_retries_total[1m]))')`
   — high retry rate is the distinguishing signal.
2. `query_metrics('sum by (code) (rate(edap_http_requests_total[1m]))')` —
   total request volume may rise together with retries.
3. `query_metrics('sum by (route) (rate(edap_http_requests_total[1m]))')` and
   latency histograms — retries often amplify fast-failing requests.
4. `k8s_logs` / service logs — look for repeated `retrying` lines and the
   upstream status.
5. `search_runbook("HTTP 5xx gateway retry storm retries upstream 500")`.

### Resolution

Stop or cap retries (or add a circuit breaker / backoff with jitter), then fix
the upstream. This is a configuration change and requires approval; the agent
must not edit production retry policy on its own.

## Evidence checklist

Quote the 5xx ratio or error rate and one distinguishing metric: latency
timeout (variant A) or retry rate (variant B). Without a rate or retry
observation, do not claim a root cause.
