# Pod Pending Runbook

## Symptoms and alerts

A pod stays in `Pending` and is **not scheduled to a node**. The Prometheus alert
`KubePodPendingFault` fires when `kube_pod_status_phase{phase="Pending"} == 1`
combined with `kube_pod_status_scheduled{condition="false"} == 1` in the
`faults` namespace. `KubePodPendingFault` is routed to the EDAP gateway as a
`pod_pending` incident.

Do not confuse a scheduling failure with `ImagePullBackOff`: an image-pull pod
is also in phase `Pending`, but it has already been scheduled. That is why the
alert requires the "not scheduled" condition and the `pod_pending` rule does not
cover image-pull faults. If a `Pending` pod has `PodScheduled=True`, check the
image-pull runbook instead.

## Variant A: Insufficient CPU

The most common cause is a container request larger than any node's allocatable
CPU (for example a 100-core request on a two-node kind cluster). The scheduler
reports `FailedScheduling` with a message such as:

```text
0/2 nodes are available: 1 Insufficient cpu, 1 node(s) had untolerated taint(s).
```

### Diagnosis steps

1. `k8s_describe(kind="pod", namespace="faults", name="<pod>")` — read the pod
   `phase`, `PodScheduled=False` condition reason `Unschedulable`, and the
   scheduler message. Look for `Insufficient cpu`.
2. `k8s_events(namespace="faults", kind="Pod", name="<pod>", limit=20)` —
   confirm repeated `FailedScheduling` events.
3. `query_metrics('sum by (phase) (kube_pod_status_phase{namespace="faults"})')`
   — count Pending pods to see whether this is a single pod or a capacity-wide
   problem.
4. `query_metrics('sum by (pod) (kube_pod_container_resource_requests{namespace="faults",resource="cpu"})')`
   — compare the requested CPU with node allocatable capacity if the cluster is
   already busy.
5. `search_runbook("Pod Pending Insufficient cpu FailedScheduling")` — retrieve
   this runbook for the standard remediation.

### Resolution

The usual fixes are to lower the pod's CPU request to a realistic value, add a
node or larger node pool, or remove the competing workload. This runbook is
read-only: propose the change, do not execute it. Scaling or changing production
workloads requires human approval through the executor.

## Variant B: nodeSelector / taint mismatch

The pod requests a node label or toleration that no node provides. Scheduler
events contain phrases such as `node selector` or `untolerated taint` instead of
`Insufficient cpu`. The pod remains `Pending` with `PodScheduled=False`.

### Diagnosis steps

1. `k8s_describe(kind="pod", namespace="faults", name="<pod>")` — inspect
   `nodeSelector`, tolerations and the scheduler message. Typical message:
   `0/2 nodes are available: 2 node(s) didn't match Pod's node affinity/selector`.
2. `k8s_describe(kind="node", namespace="", name="<node>")` — check node labels
   and taints.
3. `k8s_events(namespace="faults", kind="Pod", name="<pod>")` — confirm the
   `FailedScheduling` reason.
4. `search_runbook("nodeSelector mismatch Pending FailedScheduling node affinity")`.

### Resolution

Fix the `nodeSelector` to match an existing node label, add the label/taint
tolerance to the node pool, or remove the selector. Propose the change and route
through approval; do not label production nodes directly from the agent.

## Evidence checklist

A diagnosis of `pod_pending` should cite at least one scheduler event containing
`FailedScheduling` together with the specific reason (`Insufficient cpu`,
`node selector`, `untolerated taint`, or `unbound immediate PersistentVolumeClaims`).
If the pod is already gone or the events are empty, report
`insufficient_evidence` instead of guessing.
