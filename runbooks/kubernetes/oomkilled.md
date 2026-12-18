# OOMKilled Runbook

## Symptoms and alerts

The container was killed by the kernel out-of-memory killer. The alert
`KubePodOOMKilledFault` fires when
`kube_pod_container_status_last_terminated_reason{reason="OOMKilled"} == 1` and
the last termination happened within the last 300 seconds. The sticky
`last_terminated_reason` gauge stays set after a restart, so the time window is
required; without it the alert would fire forever and pollute later scenarios.

Typical evidence: `reason=OOMKilled`, `exit code 137`, `restartCount` rising, and
a container memory limit that is close to or below the observed working set.

## Variant A: memory limit too low

The application's steady-state or startup memory exceeds the container limit
(for example a 32Mi limit while the process allocates 200Mi). Events show the
container was killed with exit code 137 and the last state terminated with
reason `OOMKilled`.

### Diagnosis steps

1. `k8s_describe(kind="pod", namespace="faults", name="<pod>")` — inspect
   `lastState.terminated.reason=OOMKilled`, `exitCode=137`, container limits and
   restart count.
2. `k8s_events(namespace="faults", kind="Pod", name="<pod>")` — look for
   `OOMKilling` / `Back-off restarting failed container`.
3. `k8s_logs(namespace="faults", pod="<pod>", container="app", tail_lines=100)`
   — check for a `Killed` line or memory allocation error.
4. `query_metrics('max by (pod) (container_memory_working_set_bytes{namespace="faults"})')`
   — compare working set with the configured memory limit.
5. `search_runbook("OOMKilled exit code 137 memory limit too low")`.

### Resolution

Raise the memory limit only after checking node capacity, or reduce the memory
footprint (for example a smaller buffer or streaming instead of buffering). Use
`calculate_capacity` when the change implies a larger replica footprint. All
workload changes need human approval.

## Variant B: memory growth under load

The limit is reasonable at steady state, but memory grows with traffic or a
leak until the container is killed. Distinguish this from variant A by checking
the working-set time series over the scenario window: a rising trend followed by
a reset after the restart, rather than a flat working set over the limit.

### Diagnosis steps

1. `query_metrics('max by (pod) (container_memory_working_set_bytes{namespace="faults"})')`
   — inspect the trend and the moment of the restart.
2. `k8s_describe(kind="pod", namespace="faults", name="<pod>")` — confirm
   `OOMKilled` and the time of last termination.
3. `k8s_logs(namespace="faults", pod="<pod>", container="app", tail_lines=100)`
   — look for allocation errors, cache growth, or a memory-intensive workload.
4. `search_runbook("OOMKilled memory growth under load working set")`.

### Resolution

Apply a short-term guard (lower concurrency, cache bound) and a real fix (leak
fix or right-sized limit). Do not simply keep raising the limit: that moves the
failure to the node. Propose the change with evidence and require approval.

## Evidence checklist

Quote the `OOMKilled` / exit code 137 observation from pod state or events, and
include the memory working-set value or limit. If the termination reason is
`Error` or `Completed` instead, this is not an OOMKilled incident.
