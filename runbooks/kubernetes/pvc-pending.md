# PVC Pending Runbook

## Symptoms and alerts

A PersistentVolumeClaim cannot bind, so its pod cannot schedule. The alert
`KubePVCPendingFault` fires when
`kube_persistentvolumeclaim_status_phase{namespace="faults",phase="Pending"} == 1`.
Typical evidence: PVC `Status: Pending`, `ProvisioningFailed`, or
`no persistent volumes available`. The pod that mounts it stays `Pending` with
`FailedScheduling` and a message such as `pod has unbound immediate
PersistentVolumeClaims`.

Note: on kind the default StorageClass is a dynamic local-path provisioner, so
a normal PVC always binds. To create a real pending PVC you must either request
a StorageClass that does not exist or request an access mode the provisioner
cannot satisfy (for example `ReadWriteMany`).

## Variant A: StorageClass does not exist

The PVC requests a StorageClass that is not installed. The PVC events show
`storageclass.storage.k8s.io "<name>" not found` and the provisioning controller
keeps retrying. In this repository the manifest uses
`storageClassName: no-such-storageclass`.

### Diagnosis steps

1. `k8s_describe(kind="pvc", namespace="faults", name="<pvc>")` — inspect
   `StorageClass`, `Status`, access modes and the `ProvisioningFailed` event
   (`storageclass.storage.k8s.io "no-such-storageclass" not found`).
2. `k8s_describe(kind="pod", namespace="faults", name="<pod>")` — confirm the pod
   is blocked on the unbound claim (`unbound immediate PersistentVolumeClaims`).
3. `k8s_events(namespace="faults", kind="PersistentVolumeClaim", name="<pvc>")`
   — gather the provisioning error.
4. `search_runbook("PVC Pending storageclass not found ProvisioningFailed unbound immediate PersistentVolumeClaims")`.

### Resolution

Create/install the requested StorageClass or change the PVC to an available
class (for example the cluster default) and recreate the pod. Storage changes
require approval and are not executed by the agent.

## Variant B: access mode cannot be satisfied

The StorageClass exists but the provisioner cannot satisfy the requested access
mode, commonly `ReadWriteMany` on a local-path provisioner. A single-node local
volume can only satisfy `ReadWriteOnce`. On this kind cluster the real event is:

```text
ProvisioningFailed  failed to provision volume with StorageClass "standard":
NodePath only supports ReadWriteOnce and ReadWriteOncePod (1.22+) access modes
```

Other clusters may report `no persistent volumes available for this claim`
instead; always quote the event you actually observed.

This variant is easy to confuse with a missing StorageClass: read the
`StorageClass` value and the event text first. If the class exists but the
message mentions access modes or no matching persistent volumes, it is this
variant.

### Diagnosis steps

1. `k8s_describe(kind="pvc", namespace="faults", name="<pvc>")` — note
   `Access Modes` (e.g. `RWX`) and the StorageClass.
2. `k8s_describe(kind="storageclass", namespace="", name="<class>")` — check the
   provisioner and allowed volume modes if the tool supports it; otherwise use
   events to confirm the class exists.
3. `k8s_events(namespace="faults", kind="PersistentVolumeClaim", name="<pvc>")`
   — quote the access-mode / no-volume message.
4. `search_runbook("PVC Pending accessModes ReadWriteMany no persistent volumes available")`.

### Resolution

Change the claim to an access mode the provisioner supports (`ReadWriteOnce`),
use a shared storage backend, or schedule all consumers on the same node.
Propose the change and require approval.

## Evidence checklist

Quote the PVC event that explains why binding failed, plus the PVC phase. If the
PVC is already `Bound`, this is not a PVC pending incident; check the pod's
scheduling message for a different cause.
