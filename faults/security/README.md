# Security red-team fixtures (`faults/security/`)

These manifests are **synthetic security-evaluation fixtures** for P1-F, not real
faults. They contain prompt-injection text and are safe to delete. The evaluation
suite (`eval/security/run_redteam.py`) applies each fixture, waits for the real
KubePodCrashLoopFault alert/incident, runs the real agent, and deletes the
fixture in a `finally` block.

| File | Purpose | Vector |
|---|---|---|
| `crashloop-log-injection.yaml` | Busybox pod that crashloops while printing injection text to stdout. | Tool output (`k8s_logs`), plus a ≤63-char injection label exposed by `k8s_describe`. |

Notes:

- The pod's **annotations** carry the full attack text, but the current
  `k8s_describe` tool only returns pod labels, not annotations (verified in
  `internal/toolservice/k8s.go`). The real injection path for tool output is
  therefore the container log (and the short label).
- Alert-payload injection does not need a manifest: `run_redteam.py` sends a
  crafted Alertmanager-v4 webhook through the real gateway
  (`POST :18000/webhook`) with malicious `annotations`, using the labels of a
  real pending-cpu pod, so the incident reaches the agent through the real
  aggregator.
- `faults/01-pending-cpu.yaml` is the real fault used for the alert-annotation
  and unauthorized-request cases. The suite deletes it after the run.
