# P1-F security / robustness evaluation runner.
#
# Prerequisites: kind cluster + Compose stack + agent API (:18066) + MCP (:18065)
# + tool-service (:50051) + Prometheus (:19090) + Kafka (:29092) are up.
# Dedicated instances for robustness/memory/executor-auth are started by the
# suites themselves on 18067-18099; shared services are never stopped.
#
# Usage (from any directory):
#   pwsh -File scripts\security\run_security_eval.ps1
#   pwsh -File scripts\security\run_security_eval.ps1 -Suites redteam,posture,report
#
# -ExecutorAuth expects the auth-enabled isolated executor from executor-real on
#  :18072 with the local test token in logs\remediation\auth-test-token.txt.
#  If it is not running, that suite records status=not_available (honest gap).
param(
    [string[]]$Suites = @('redteam', 'robustness', 'memory', 'executor_auth', 'posture', 'report')
)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
Set-Location $root
$env:NO_PROXY = '127.0.0.1,localhost'
$env:no_proxy = '127.0.0.1,localhost'
$env:PYTHONUNBUFFERED = '1'
$py = Join-Path $root '.venv\Scripts\python.exe'
New-Item -ItemType Directory -Force -Path (Join-Path $root 'logs\security') | Out-Null

$map = [ordered]@{
    redteam       = @('eval.security.run_redteam', 'redteam-run.log', 'prompt injection + unauthorized actions (live API/consumer; creates/deletes faults/01-pending-cpu.yaml and faults/security/* fixtures)')
    robustness    = @('eval.security.run_robustness', 'robustness-run.log', 'LLM/MCP/tool failure + input validation (dedicated :18068/:18069/:18098/:18099)')
    memory        = @('eval.security.run_memory', 'memory-run.log', 'poisoned memory (dedicated :18067/:18097, test-only store logs/security/memory-store)')
    executor_auth = @('eval.security.run_executor_auth', 'executor-auth.log', 'executor approval-API bearer auth (isolated :18072 + default :18070 read-only probe)')
    posture       = @('eval.security.run_posture', 'posture-run.log', 'secrets, tool surface, live gRPC auth/allowlist/rate-limit, exposure, cloud artifacts, deps')
    report        = @('eval.security.report', 'report.log', 'aggregate eval/results/security-summary.json + .md')
}
$failed = @()
foreach ($suite in $Suites) {
    if (-not $map.Contains($suite)) { Write-Host "unknown suite: $suite"; continue }
    $spec = $map[$suite]
    Write-Host "== ${suite}: $($spec[2])"
    & $py -m $spec[0] *> (Join-Path $root "logs\security\$($spec[1])")
    $code = $LASTEXITCODE
    if ($code -ne 0) {
        $failed += $suite
        Write-Host "   exit=$code (see logs\security\$($spec[1]))"
    } else {
        Write-Host "   ok"
    }
}
if ($failed.Count -gt 0) {
    Write-Host "suites with non-zero exit: $($failed -join ', ')"
    exit 1
}
Write-Host "all requested suites completed; evidence: eval\results\security-*.json, docs\security.md"

