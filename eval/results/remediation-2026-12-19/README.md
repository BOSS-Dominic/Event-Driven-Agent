# P0-A real Kubernetes remediation — committed evidence snapshot (2026-12-19)

This directory is the **committed, reviewable snapshot** of the P0-A live
remediation evidence. Originals were written under gitignored
`logs/remediation/` (which also contains executor/notify logs and the local
test token); the files here are the key state/audit/metrics/K8s/RBAC/UI
artifacts selected from that run. No bearer tokens or `.env` secrets are
included.

Source: isolated real executor `:18071`, topic `actions_real`, group
`executor-real`, DB `edap_remediation`, backend `kubernetes`, OPA policy
`deploy/policies/remediation.rego`, allowed namespace `faults`. Normal Compose /
kind executors were left on the simulated path. See
[docs/remediation.md](../../../docs/remediation.md) for the design, commands and
gaps.

## Real LLM-emitted action (root approved and verified)

| File | What it shows |
|---|---|
| `real-agent-action-final.json` | final action record for `72da934c-1ee0-51f7-b36a-d80912ac99bb` (incident `8a6a66db-…`, prompt `2026-12-19.2`): `operation=patch_resources`, namespace `faults`, deployment `pending-cpu`, `cpu_request=2`, `cpu_limit=2`, container `app`, `requires_approval=true` |
| `real-agent-approve-response.json` | root `POST /actions/…/approve` response (HTTP 200; state `executed`) |
| `real-agent-approve-final.json` | final record with `execution_mode=kubernetes`, `verification.verified=true` (521 ms; generation 2/2, replicas 1/1, pod Running+Ready) |
| `real-agent-k8s-after.txt` | `kubectl -n faults get deploy/pods pending-cpu` + patched resources after execution |

Approval at 2026-12-19T14:31:44Z; the agent's primary action lowered CPU 100→2
so the pod could schedule on a 24-core node. The alternative “add a node” action
was text-only and correctly skipped by the real backend.

## Script-produced drills (clearly not LLM-emitted)

| File | What it shows |
|---|---|
| `pending-cpu.approve.json`, `pending-cpu.audit.json`, `pending-cpu.k8s-*.txt` | script-produced `patch_resources` drill (`f18c3c6b-…`): executed, verified in 1031 ms, pod Running |
| `deny-deny-cpu.response.json`, `deny-deny-namespace.response.json`, `deny-deny-replicas.response.json`, `deny.audit.json` | OPA denials: HTTP 403 `policy_denied` for CPU 50 (>8), namespace `kube-system`, replicas 5 (>3); state stayed `pending_approval`, no cluster change; later rejected |
| `scale.approve.json`, `scale.audit.json`, `scale.k8s-*.txt` | `scale_deployment` on `faults/scale-test` 1→2, verified 2/2 Running pods |
| `rollback.approve.json`, `rollback.audit.json` | `rollback_deployment` on `faults/rollback-test`: bad v2 → revision 1 template restored, verified 302 ms |

## Metrics / state / RBAC / auth / UI

| File | What it shows |
|---|---|
| `final-metrics.txt` | `edap_executor_*` metrics: operations verified patch 2 / scale 1 / rollback 1; `policy_denied_total 3`; verification count 4, sum 4.006 s; MTTR count 4, sum 72.99 s; `rollbacks_total 1`, `rollback_rate 0.25` |
| `final-state.txt`, `final-pending-cpu-k8s.txt` | final task state and K8s state snapshot |
| `rbac-can-i.txt` | least-privilege RBAC checks from the rendered chart: patch/update deployments + get RS + list pods in `faults` = yes; `kube-system`/`monitoring`/`default` = no; create/delete deployments = no; get secrets = no |
| `auth-matrix-unauthorized.txt`, `auth.approve.json` | bearer-auth isolated instance `:18072`: 401 without/wrong token, 200 with token, query-token only on `/ui`; authorized approve executed + verified |
| [docs/images/remediation-approval-ui.png](../../../docs/images/remediation-approval-ui.png) | approval console screenshot (`/ui`, fixed pending-card rendering): diagnosis/evidence/params/verification/audit |

## Honest limits

- Real backend was a **host binary with admin kubeconfig**, not an in-cluster
  Helm-deployed executor; RBAC was verified with `kubectl auth can-i`, not by
  running the rendered executor pod.
- Verification-failure and explicit `to_revision` paths are unit-tested only;
  live rollback used the previous-revision default.
- UI screenshot was taken on the fixed auth instance (`:18072`); `:18071` ran a
  pre-fix binary whose pending card lacked root-cause text.
- No outbox/claim: approval holds the Postgres row lock during execution +
  verification (bounded by the 60 s verify timeout).
- Default Compose/kind executor remains **simulated**; real writes are opt-in.
