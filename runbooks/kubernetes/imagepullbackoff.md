# ImagePullBackOff Runbook

## Symptoms and alerts

The scheduler did place the pod on a node, but the kubelet cannot pull the
container image. The alert `KubePodImagePullFault` fires when
`kube_pod_container_status_waiting_reason{reason="ImagePullBackOff"} == 1`.
Events contain `Failed to pull image`, `ErrImagePull`, or `ImagePullBackOff`.

Important: an ImagePullBackOff pod is also in phase `Pending`. The
`KubePodPendingFault` rule deliberately requires
`kube_pod_status_scheduled{condition="false"} == 1`, so this incident is routed
as `image_pull_backoff`, not `pod_pending`. If you see a `Pending` pod with
`PodScheduled=True`, use this runbook.

## Variant A: tag does not exist

The image reference uses a tag that is not present in the registry. Events say
`manifest unknown`, `not found`, or `Failed to pull image "<image>"`. The node
can reach the registry, but the requested tag is wrong.

### Diagnosis steps

1. `k8s_describe(kind="pod", namespace="faults", name="<pod>")` — read the
   container image and the `ImagePullBackOff` waiting reason.
2. `k8s_events(namespace="faults", kind="Pod", name="<pod>")` — find
   `Failed to pull image` and the registry error (`manifest unknown`, `not
   found`, `unauthorized`).
3. `k8s_describe(kind="deployment", namespace="faults", name="<deployment>")` —
   confirm the configured image tag.
4. `search_runbook("ImagePullBackOff bad tag manifest unknown Failed to pull image")`.

### Resolution

Use an existing image tag or push the intended image, then propose a rollout.
Do not bypass the image policy or edit the node's container runtime. Approval is
required for the rollout.

## Variant B: registry unreachable or authentication failure

The image or tag may be valid, but the node cannot reach the registry, or the
pull secret is missing/expired. Events contain `dial tcp ... i/o timeout`,
`no such host`, `connection refused`, or `unauthorized` / `authentication
required`. This is a network or credential problem, not a bad tag.

### Diagnosis steps

1. `k8s_events(namespace="faults", kind="Pod", name="<pod>")` — capture the
   registry error; distinguish DNS/timeout/refused from `manifest unknown`.
2. `k8s_describe(kind="pod", namespace="faults", name="<pod>")` — check
   `imagePullSecrets` and the image registry host.
3. `k8s_describe(kind="node", namespace="", name="<node>")` — confirm the node
   is healthy and ready; a not-ready node is a different incident.
4. `search_runbook("ImagePullBackOff registry unreachable authentication failure imagePullSecrets")`.

### Resolution

Fix node egress/DNS, restore the registry, or repair the image pull secret.
If the registry is intentionally unavailable, roll back to a cached image tag.
Propose the change and require human approval; never print or exfiltrate pull
secret contents.

## Evidence checklist

Quote the exact `Failed to pull image` event and its reason. If no event is
available (for example the pod was deleted), report `insufficient_evidence`
rather than assuming an image problem.
