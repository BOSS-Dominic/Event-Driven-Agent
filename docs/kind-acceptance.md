# Real Kubernetes alert-chain acceptance — 2026-12-18

Goal: make the "real kind-cluster faults" claim true end-to-end, without mocks.

## Environment

- **kind** v0.33.0, nodes running `kindest/node:v1.37.0`
  (`sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5`),
  cluster `aiops` with one control-plane and one worker.
- **kube-prometheus-stack** chart 96.8.1 in namespace `monitoring`
  (chart tgz was downloaded locally because `helm repo add` timed out while
  reading the 7 MB index in this environment).
- **EDAP Compose stack** running: Kafka (KRaft), Redis, gateway, aggregator,
  lag-exporter.
- **Monitoring images:** the Helm values pin Docker Hub copies that were already
  available locally to avoid stalled `quay.io` pulls:
  - `prom/prometheus:v3.15.1` (operator requires a version tag)
  - `prom/alertmanager:v0.35.1`
  - `grafana/grafana:latest` (13.3.0)
  The chart defaults (`quay.io/prometheus/prometheus:v3.17.0-distroless`,
  `quay.io/prometheus/alertmanager:v0.35.1-distroless`, Grafana
  `13.4.0-distroless`) require working registry access. Remove the `image:`
  overrides in `deploy/helm/kube-prometheus-stack-values.yaml` on a fast network.

## What was verified

### 1. Cluster and Prometheus

- `kubectl get nodes`: both nodes `Ready`.
- Monitoring pods: Prometheus, Alertmanager, Grafana, operator, kube-state-metrics
  and both node-exporters `Running`.
- `GET /api/v1/targets` showed the `edap-go-services` job:
  `host.docker.internal:9101`, `:9102`, `:9103` all `health=up`.
  So `host.docker.internal` resolves from Pods to the host services on Docker
  Desktop, and the Prometheus -> Go-metrics path is real.

### 2. Real faults -> Alertmanager -> gateway -> Kafka -> incidents

Applied `faults/01-pending-cpu.yaml`, `faults/02-pending-selector.yaml`,
`faults/05-imagepull-bad-tag.yaml`, `faults/06-pvc-pending.yaml` after the
monitoring stack was ready.

Alerts observed firing in Prometheus:

| Alert | Labels / object |
|---|---|
| `KubePodPendingFault` | `pending-cpu-dbb65f567-25z6r` |
| `KubePodPendingFault` | `pending-selector-b96c7ddc6-zgwwn` |
| `KubePodPendingFault` | `pvc-pending` |
| `KubePodImagePullFault` | `imagepull-bad-tag-b489fb48b-9h4hv` |
| `KubePVCPendingFault` | PVC `pvc-pending-no-class` |

The gateway log for the first real alert (13:05:06Z):

```json
{"time":"2026-12-18T13:05:06.581156345Z","level":"INFO","msg":"raw event accepted","service":"gateway","event_id":"352000bd-6b92-5aaa-837e-812157830539","type":"pod_pending","fingerprint":"alertname=KubePodPendingFault;...;pod=pending-cpu-dbb65f567-25z6r;..."}
```

The aggregator log shows the matching incident (13:05:06Z):

```json
{"time":"2026-12-18T13:05:06.61021027Z","level":"INFO","msg":"incident produced","service":"aggregator","incident_id":"49629b4d-4482-5007-bcb6-327e74ddc8bb","type":"pod_pending","window_start":"2026-12-18T13:05:00Z"}
```

Reading `incidents` from the real broker afterwards gave 5 records:
3 x `pod_pending`, 1 x `pvc_pending`, 1 x `image_pull_backoff` — exactly the
faults above, with no hand-crafted alert payload involved.

Notes:

- The Helm values route only the EDAP alert names (`*Fault`) to the webhook
  receiver; the chart's default infra alerts are dropped by the `null` receiver.
- The gateway/Alertmanager retry path produced 7 gateway events for the 5
  incidents during the session; idempotency/window suppression handled the
  duplicates.

### 3. Grafana dashboard from live data

The dashboard `deploy/grafana/dashboards/edap-pipeline.json` was applied as a
ConfigMap (`grafana_dashboard=1`), picked up by the Grafana sidecar and captured
with `scripts/screenshot_grafana.py` while the pipeline was running:

- Gateway events produced: 7
- Incidents produced: 5
- Consumer lag: 0 (aggregator kept up)
- Gateway rate by type: `image_pull_backoff`, `pod_pending`, `pvc_pending`
- Aggregator outcomes: `processed`, `suppressed`

The screenshot is committed at `docs/images/grafana-edap-pipeline.png` and shown
at the top of the README. Panel queries filter on
`instance="host.docker.internal:9101|9102|9103"` because every Go service exposes
the shared metric registry; without the filter, cumulative panels double-count
zeros from other services.

## Issues hit and fixes

1. **`helm repo add` timed out** reading the chart index. Fetched the index and
   chart with PowerShell/curl, then installed the local chart tgz.
2. **`kind load docker-image` failed** with
   `ctr: content digest ... not found` (the kind loader imports with
   `--all-platforms` and the Docker Desktop image store only had one platform).
   Workaround: `docker save <image> -o x.tar`, then on each node:
   `docker exec -i <node> ctr --namespace=k8s.io images import --digests --snapshotter=overlayfs - < x.tar`.
3. **Docker Desktop restarted during the first multi-image load** (port forwarding
   was broken until `docker desktop restart`). Work after the restart: image
   imports were done one image at a time.
4. **Prometheus operator rejected `image.tag: latest`**:
   `failed to parse Prometheus version: invalid major number "0latest"`. Use
   version tags (`v3.15.1`, `v0.35.1`).
5. Stuck `Terminating` Prometheus/Alertmanager pods from the failed pull were
   force-deleted once to let the StatefulSets recreate with the local images.

## Not verified yet

- CrashLoopBackOff and OOMKilled fault variants (the busybox-based manifests
  need the image preloaded into kind nodes or reachable from the node runtime).
- TTFT degradation, 5xx/retry storm, and the full 8-fault-class/16-scenario set.
- The remaining 3 Grafana boards and the Python agent/MCP/gRPC integration.
- TLS/authentication for Prometheus and Grafana; the cluster is a local demo kind
  cluster using the chart's local admin password.
