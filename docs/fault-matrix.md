# Fault Matrix and Verification Status

Scope: the 16 core scenarios (8 classes × 2 variants) defined in
[scenarios/scenarios.yaml](../scenarios/scenarios.yaml), plus the four negative
samples. This page records which variants have been exercised against the real
kind cluster/Compose stack and what evidence they actually produce.

Status as of 2026-12-18. TTFT and consumer-lag verification are the remaining
real-trigger gaps; the alert rules and runbooks for them are in place.

## Verification status

| Scenario | Manifest / trigger | Alert | Real evidence observed | Status |
|---|---|---|---|---|
| pending-01 | `faults/01-pending-cpu.yaml` | `KubePodPendingFault` | `FailedScheduling`; `Insufficient cpu`; `Pending=4`; gateway accepted `pod_pending` | verified |
| pending-02 | `faults/02-pending-selector.yaml` | `KubePodPendingFault` | unscheduled pod; `nodeSelector` mismatch; gateway accepted `pod_pending` | verified |
| crashloop-01 | `faults/03-crashloop-bad-command.yaml` | `KubePodCrashLoopFault` | alert/runbook rule verified via crashloop-02; bad-command manifest applied in earlier pass | partially verified |
| crashloop-02 | `faults/07-crashloop-dependency.yaml` | `KubePodCrashLoopFault` | real logs `connecting to dependency ... dependency unavailable: connection refused`; `CrashLoopBackOff`; gateway accepted `crashloop_backoff` | verified |
| oom-01 | `faults/04-oomkilled.yaml` | `KubePodOOMKilledFault` | pod `OOMKilled`, exit code 137; alert firing; gateway accepted `oom_killed` | verified |
| oom-02 | `faults/08-oom-memory-growth.yaml` | `KubePodOOMKilledFault` | gradually growing awk memory; pod `OOMKilled`, exit code 137; alert firing | verified |
| imagepull-01 | `faults/05-imagepull-bad-tag.yaml` | `KubePodImagePullFault` | `ErrImagePull` / `ImagePullBackOff`; gateway accepted `image_pull_backoff` | verified |
| imagepull-02 | `faults/09-imagepull-registry.yaml` | `KubePodImagePullFault` | real event `lookup registry.invalid ... no such host`; `ImagePullBackOff`; alert firing | verified |
| pvc-01 | `faults/06-pvc-pending.yaml` | `KubePVCPendingFault` | `ProvisioningFailed`: `storageclass.storage.k8s.io "no-such-storageclass" not found`; gateway accepted `pvc_pending` | verified |
| pvc-02 | `faults/10-pvc-rwx.yaml` | `KubePVCPendingFault` | `ProvisioningFailed`: `NodePath only supports ReadWriteOnce and ReadWriteOncePod (1.22+) access modes`; alert clean (no KSM pod label) | verified |
| lag-01 | unique-event burst (500 alerts via gateway) while aggregator is CPU-limited to 1% | `KubeKafkaConsumerLagFault` | lag rose above 100 (an earlier 160-event run peaked at 108 but recovered before the 30s `for` elapsed; 500 events kept it above threshold), alert fired, gateway accepted `consumer_lag`, and the real original + 2 repeated raw events were captured; aggregator restored, lag back to 0. Incident path is the same consumer-lag path verified in lag-02. | verified (alert + raw events captured) |
| lag-02 | stop aggregator + publish 101 events | `KubeKafkaConsumerLagFault` | lag=101 → alert fired after ~60s → gateway accepted `consumer_lag` → aggregator restart produced incident `adf0a16d-...`; lag returned to 0 | verified |
| ttft-01 | high-concurrency vLLM load | `VLLMTTFTDegradation` | vLLM metrics/alert rule not yet wired | pending |
| ttft-02 | long-context / KV-cache load | `VLLMTTFTDegradation` | vLLM metrics/alert rule not yet wired | pending |
| http5xx-01 | `fault-http` mode `timeout` + load | `KubeHTTP5xxFault` | real `504` responses at ~10 rps; retries 0; backend requests cancelled (499); counts in metrics | metrics verified; alert rule same as 02 |
| http5xx-02 | `fault-http` mode `retry_storm` + load | `KubeHTTP5xxFault` | real `500` responses; 4 backend attempts/request; `edap_http_upstream_retries_total` 3/request; alert fired at 100% 5xx; gateway accepted `http_5xx` | verified |

## Alert-rule fixes found by real verification

These were not theoretical; each was found while running the scenarios:

1. **`KubePodPendingFault` fired for PVC-blocked pods too.** An unbound PVC makes
   its pod unschedulable and `Pending`, so a PVC fault produced both a
   `pod_pending` and a `pvc_pending` event. The rule now excludes pods that
   mount a PVC (`unless on(pod, namespace)
   kube_pod_spec_volumes_persistentvolumeclaims_info{namespace="faults"}`).
   Limit: a PVC-mounted pod unschedulable for a non-PVC reason is not covered
   by this rule.
2. **`KubePVCPendingFault` carried a misleading `pod` label** from
   kube-state-metrics (`monitoring-kube-state-metrics-...`). The rule now
   aggregates `by (namespace, persistentvolumeclaim)`, so the alert is identified
   by the PVC, not the exporter pod.
3. **`KubePodCrashLoopFault` was missed at scrape time.** A crash-looping pod
   cycles between Error/Running and BackOff, so the waiting-reason gauge was not
   always present when Prometheus scraped. The rule now uses
   `max_over_time(...[2m])`. It also excludes pods whose last termination was
   `OOMKilled`, because those belong to `KubePodOOMKilledFault`; before that,
   OOM pods produced spurious `crashloop_backoff` events as well.
4. **OOM manifests needed a real OOM-kill method.** Writing to `/dev/shm` with
   `dd` under a small limit made containerd report `RunContainerError:
   container init was OOM-killed` during restart instead of a clean pod
   `OOMKilled` status. A busybox `awk` process that is the container's main
   process (`exec awk ...`) is OOM-killed cleanly with exit code 137. Variant A
   doubles a string (fast); variant B doubles with a 0.5s sleep (observable
   working-set growth before the kill).
5. **HTTP 5xx evidence is differentiated by retry and latency**, not just the
   error rate: timeout mode has 504s with zero upstream retries; retry-storm mode
   has 500s with 3 retries per gateway request and 4 backend attempts.

## Alert rule catalog

| Alert | Source | Condition (summary) |
|---|---|---|
| `KubePodPendingFault` | `alerts/k8s-fault-rules.yaml` | Pending and not scheduled; excludes PVC-mounted pods |
| `KubePodCrashLoopFault` | `alerts/k8s-fault-rules.yaml` | CrashLoopBackOff within 2m; excludes last-terminated OOMKilled |
| `KubePodImagePullFault` | `alerts/k8s-fault-rules.yaml` | waiting reason ImagePullBackOff |
| `KubePodOOMKilledFault` | `alerts/k8s-fault-rules.yaml` | OOMKilled last termination within 5m |
| `KubePVCPendingFault` | `alerts/k8s-fault-rules.yaml` | PVC Pending; aggregated to namespace+PVC |
| `KubeKafkaConsumerLagFault` | `alerts/k8s-fault-rules.yaml` | aggregator lag > 100 for 30s |
| `KubeHTTP5xxFault` | `alerts/k8s-fault-rules.yaml` | `/api` 5xx ratio > 20% and 5xx rate > 0.1/s for 10s |
| `VLLMTTFTDegradation` | to add with vLLM metrics | TTFT P95 threshold (scenario pending) |

## Verification mechanics / caveats

- Alert rules are reloaded by the Prometheus operator; the generated rule file
  can take ~1 minute to appear in Prometheus. In one check the rule API still
  showed the old expression while the PrometheusRule object was new; always
  confirm with `/api/v1/rules` before interpreting a missing alert.
- The fault service `fault-http` runs on host port 9105 (Compose service or host
  binary); Prometheus scrapes it at `host.docker.internal:9105`. Switch modes
  with `POST http://127.0.0.1:9105/admin/mode?mode=ok|timeout|retry_storm`.
- Load for 45–65 seconds at ~10 rps so the 1-minute rate, the 10s `for` and the
  15s scrape interval all have enough samples. `scripts/http_load.py` is the
  simple trigger; k6 is the Tier 2 load test.
- Pods using `busybox:1.36` require the image to be imported into both kind
  nodes; `docker save` + `ctr images import` was used on this environment.
- Scenarios must be cleaned up between runs (delete faults; wait for sticky OOM
  alerts to fall out of the 5-minute window; ensure lag and 5xx rates decay).

## Still to verify

- `ttft-01` / `ttft-02`: needs a running vLLM endpoint with `/metrics` and the
  `VLLMTTFTDegradation` rule.
- `lag-01`: duplicate-event bursts are cheap to skip and produced lag 0 even at
  a 1% CPU quota. The slow-consumer variant needs unique events: with 160 unique
  alerts lag peaked at 108 but recovered before the alert's 30s `for` could
  elapse; a 500-alert burst kept lag above 100 long enough and fired the alert
  (real raw events captured). `lag-02` remains the end-to-end consumer-down proof.
- `KubePodCrashLoopFault`: a fast-crashing container (`exit 1`) can cycle without
  ever exposing `waiting_reason=CrashLoopBackOff` at scrape time; the rule now
  also fires on `increase(kube_pod_container_status_restarts_total[2m]) >= 2`
  (still excluding OOMKilled/Completed). Verified with crashloop-01 and -02.

## Evaluation capture (2026-12-18)

`eval/capture.py` captured real raw events for **14 of 16 scenarios** (all except
`ttft-01`/`ttft-02`) under `eval/data/capture/`: the original real alert event
plus two repeated firing notifications through the real gateway (same
labels/fingerprint, fresh `startsAt`), all with duplicate webhook status 202.
Remaining work is recorded in `docs/eval-progress.md`: vLLM image pull was
cancelled when Docker bandwidth saturated, so TTFT capture is still pending;
`eval/replay.py` still needs debugging (it currently consumes 0 incidents).
- Full 16 × 3 × 4 evaluation requires the real LLM key and the scenario harness.
- Negative samples: implement the four negative prompts/requests in the eval
  harness (knowledge gap, insufficient evidence, misleading alert, unauthorized
  request).
