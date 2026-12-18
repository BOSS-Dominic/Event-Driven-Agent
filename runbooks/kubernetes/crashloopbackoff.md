# CrashLoopBackOff Runbook

## Symptoms and alerts

The pod is scheduled but its container keeps exiting and restarting. The alert
`KubePodCrashLoopFault` fires when
`kube_pod_container_status_waiting_reason{reason="CrashLoopBackOff"} == 1`.
Evidence typically includes the waiting reason `CrashLoopBackOff`, the event
`Back-off restarting failed container`, and a rising restart count.

## Variant A: bad command or configuration

A wrong command, missing executable, bad config file, or missing environment
variable makes the container exit immediately. The container logs usually show
the concrete failure, such as `exec: "serve": executable file not found in
$PATH` or a configuration parse error. A deployment that mounts a ConfigMap or
Secret with the wrong name shows mount/`CreateContainerConfigError` events or
missing file errors.

### Diagnosis steps

1. `k8s_describe(kind="pod", namespace="faults", name="<pod>")` — check
   `waiting.reason=CrashLoopBackOff`, `restartCount`, last terminated reason and
   exit code.
2. `k8s_logs(namespace="faults", pod="<pod>", container="app", tail_lines=100)`
   — read the application error and the command being run.
3. `k8s_events(namespace="faults", kind="Pod", name="<pod>")` — confirm
   `Back-off restarting failed container`.
4. `search_runbook("CrashLoopBackOff bad command configuration Back-off restarting failed container")`.

### Resolution

Correct the command/args and the referenced configuration, then propose a
rollout. Never edit production workloads directly or delete pods to clear the
symptom; the executor's approval flow handles the change.

## Variant B: dependency unavailable

The app starts but exits because a dependency (database, cache, upstream HTTP
service) cannot be reached: connection refused, DNS failure, or a timeout. Logs
show e.g. `connect: connection refused` while the pod itself is healthy at the
container level. This differs from a bad command: the binary exists and starts,
then fails during initialisation.

### Diagnosis steps

1. `k8s_logs(namespace="faults", pod="<pod>", container="app", tail_lines=100)`
   — capture the dependency error and the host/port it tried to reach.
2. `k8s_describe(kind="pod", namespace="faults", name="<pod>")` — check that the
   dependency's service/endpoints exist and whether the pod is in the expected
   namespace.
3. `k8s_events(namespace="faults", kind="Pod", name="<pod>")` — check for
   connection or DNS events.
4. `query_metrics('sum by (code) (rate(edap_http_requests_total[5m]))')` or the
   dependency's own availability metric to confirm whether the dependency is
   down.
5. `search_runbook("CrashLoopBackOff dependency unavailable connection refused")`.

### Resolution

Restore the dependency first, or point the service at the correct address. If
the dependency is intentionally down, pause the deployment rather than letting
it crash-loop. Propose the action and require approval; a restart alone does not
fix a missing dependency.

## Evidence checklist

A diagnosis must quote either the application error from logs or the
`Back-off restarting failed container` event. If logs are empty and the pod has
already restarted into a healthy state, report `insufficient_evidence`.
