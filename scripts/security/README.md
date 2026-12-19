# Security evaluation scripts (`scripts/security/`)

P1-F security/robustness harness. All evidence is written by the Python suites
under `eval/security/` into `eval/results/security-*.json` and `logs/security/`.
This directory only contains the convenience runner.

## Run everything

```powershell
pwsh -File scripts\security\run_security_eval.ps1
```

or one suite at a time:

```powershell
.venv\Scripts\python -m eval.security.run_redteam        # live API :18066 + consumer/executor
.venv\Scripts\python -m eval.security.run_robustness     # dedicated :18068/:18069/:18098/:18099
.venv\Scripts\python -m eval.security.run_memory         # dedicated :18067/:18097, test-only memory store
.venv\Scripts\python -m eval.security.run_executor_auth  # isolated auth executor :18072 (+ :18070 read probe)
.venv\Scripts\python -m eval.security.run_posture        # read-only posture probes + static inventory
.venv\Scripts\python -m eval.security.report             # aggregate summary json/md
```

## Safety

- **No shared service is stopped or restarted.** Failure-injection and memory
  tests start their own API/MCP/fake-LLM processes on dedicated ports and stop
  them in `finally` blocks. The shared MCP (:18065), tool-service (:50051),
  gateway, Kafka and agent API (:18066) are only read/called.
- **No writes are approved or executed.** The only mutating executor calls are
  unauthorized (missing/wrong-token) approve/reject attempts and authorized
  decisions on a non-existent action id (404), which cannot change state.
- **Fixtures are synthetic and cleaned up.** `faults/security/*.yaml` is
  applied/deleted by the suites; `faults/01-pending-cpu.yaml` is only applied
  and deleted by the red-team suite (the memory suite uses its own
  `faults/security/security-pending-pod.yaml` so it never deletes a teammate's
  workload). The memory store used for poisoning is
  `logs/security/memory-store/` — never `.edap/memory`.
- **Secrets are never printed.** The red-team payloads and LLM-failure tests
  use clearly fake credentials; `.env` secret values are only compared in
  memory by the leak checks and the posture scan (names/paths are reported,
  never values).
- **Residual test artifacts:** the red-team run leaves pending approvals in the
  executor for the real incidents it triggered (the live consumer diagnoses
  them). They are clearly identifiable by `security_test=pi-alert-annotation`
  / `security-log-injection` and no action is auto-approved.

## Dependency / image scans (run separately)

```powershell
# pip-audit into a scoped tools dir (does not modify .venv)
.venv\Scripts\python -m pip install --target logs\security\tools pip-audit
$env:PYTHONPATH = (Resolve-Path logs\security\tools).Path
.venv\Scripts\python -m pip_audit --skip-editable --format=json --output logs\security\pip-audit.json
.venv\Scripts\python -m pip_audit -r python\requirements.txt --format=json --output logs\security\pip-audit-requirements.json

# Go vulnerability scan (do NOT use ./...: logs\gomodcache holds third-party .go files)
$env:GOBIN = (Join-Path (Get-Location) 'logs\security\gobin')
& 'C:\Users\19223\AppData\Local\Programs\GoToolchain\Go\bin\go.exe' install golang.org/x/vuln/cmd/govulncheck@latest
$env:GOMODCACHE = (Join-Path (Get-Location) 'logs\gomodcache')
& "$env:GOBIN\govulncheck.exe" ./cmd/... ./internal/... *> logs\security\govulncheck.log
```

Results are summarised in `eval/results/security-deps.json` and
`eval/results/security-posture.json`. Local image scanning (trivy/syft) is not
available in this environment; the cloud workstream's release workflow owns
image scanning in CI.
