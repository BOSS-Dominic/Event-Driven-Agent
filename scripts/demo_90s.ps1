#requires -Version 5.1
<#
.SYNOPSIS
Run the live terminal part of the 90-second EDAP demo.

What it does:
  1. ensures the FastAPI diagnosis service is up on :18066 (starts it if needed);
  2. triggers the real `pending-cpu` Kubernetes fault;
  3. waits for `KubePodPendingFault` to fire in Prometheus (Alertmanager -> gateway
     -> aggregator -> incidents);
  4. fetches the newest `pod_pending` incident for that pod from Kafka;
  5. calls the real agent `POST /diagnose` and prints status / root cause /
     evidence citations / proposed actions;
  6. cleans the fault up and stops the API only if this script started it.

Open the Grafana boards while this runs (or before):
  http://127.0.0.1:13000/d/edap-pipeline/edap-pipeline
  http://127.0.0.1:13000/d/edap-vllm-serving/
  http://127.0.0.1:13000/d/edap-kafka-runtime/

Prerequisites: kind + monitoring port-forward 19090, Compose Kafka, host
tool-service :50051 and MCP :18065. Do not run during another fault capture.
#>
param(
    [string]$FaultManifest = 'faults/01-pending-cpu.yaml',
    [string]$AlertName = 'KubePodPendingFault',
    [string]$PodPrefix = 'pending-cpu',
    [int]$AlertTimeoutSeconds = 90,
    [int]$PauseSeconds = 2
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$env:NO_PROXY = '127.0.0.1,localhost'
$python = Join-Path $root '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $python)) { $python = 'python' }
$logs = Join-Path $root 'logs'
New-Item -ItemType Directory -Force -Path $logs | Out-Null

function Step([string]$text) {
    Write-Host ''
    Write-Host "==> $text" -ForegroundColor Cyan
}

$apiProc = $null
$apiStarted = $false
try {
    Step 'checking the FastAPI diagnosis service on :18066'
    $apiUp = $false
    try {
        $h = Invoke-RestMethod -Uri 'http://127.0.0.1:18066/healthz' -TimeoutSec 3
        $apiUp = $true
        Write-Host "API already running (agent_ready=$($h.agent_ready))"
    } catch { }
    if (-not $apiUp) {
        Write-Host 'starting python -m edap.api (log: logs\demo-api.log)'
        $apiProc = Start-Process -FilePath $python -ArgumentList @('-m', 'edap.api') -WorkingDirectory $root `
            -RedirectStandardOutput (Join-Path $logs 'demo-api.log') -RedirectStandardError (Join-Path $logs 'demo-api.err.log') `
            -PassThru -WindowStyle Hidden
        $apiStarted = $true
        $deadline = (Get-Date).AddSeconds(40)
        while ((Get-Date) -lt $deadline) {
            Start-Sleep -Seconds 1
            try {
                $h = Invoke-RestMethod -Uri 'http://127.0.0.1:18066/healthz' -TimeoutSec 2
                # agent_ready is false until the first /diagnose lazily creates the
                # agent; an HTTP 200 is enough to know the API is serving.
                if ($h.status -eq 'ok') { $apiUp = $true; break }
            } catch { }
        }
        if (-not $apiUp) { throw 'FastAPI /healthz did not become ready; see logs\demo-api.err.log' }
        Write-Host "API started (agent_ready=$($h.agent_ready); the agent is created lazily on first /diagnose)"
    }

    Step 'triggering the real pending-cpu fault'
    & kubectl delete -f $FaultManifest --ignore-not-found | Out-Null
    Start-Sleep -Seconds 2
    & kubectl apply -f $FaultManifest | Out-Null
    Write-Host 'fault applied; waiting for the real alert -> gateway -> aggregator chain...'
    $deadline = (Get-Date).AddSeconds($AlertTimeoutSeconds)
    $fired = $false
    while ((Get-Date) -lt $deadline -and -not $fired) {
        Start-Sleep -Seconds 3
        try {
            $alerts = (Invoke-RestMethod -Uri 'http://127.0.0.1:19090/api/v1/alerts' -TimeoutSec 4).data.alerts
            foreach ($a in $alerts) {
                $labels = $a.labels
                if ($a.state -eq 'firing' -and $labels.alertname -eq $AlertName -and "$($labels.pod)".StartsWith($PodPrefix)) {
                    $fired = $true
                    Write-Host ("alert firing: {0} pod={1}" -f $labels.alertname, $labels.pod)
                }
            }
        } catch { }
    }
    if (-not $fired) { throw "alert $AlertName for $PodPrefix* did not fire within $AlertTimeoutSeconds s" }
    Start-Sleep -Seconds 5

    Step 'fetching the newest incident for this pod from Kafka (incidents topic)'
    $incidentFile = Join-Path $logs 'demo-incident.json'
    & $python (Join-Path $root 'scripts\latest_incident.py') --type 'pod_pending' --pod-prefix $PodPrefix --output $incidentFile | Out-Host
    if ($LASTEXITCODE -ne 0) { throw 'latest_incident.py failed' }

    Step 'calling the real agent: POST http://127.0.0.1:18066/diagnose'
    $incidentObj = Get-Content -LiteralPath $incidentFile -Raw -Encoding UTF8 | ConvertFrom-Json
    $requestBody = @{ incident = $incidentObj } | ConvertTo-Json -Depth 60 -Compress
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    $resp = Invoke-RestMethod -Uri 'http://127.0.0.1:18066/diagnose' -Method Post -ContentType 'application/json' -Body $requestBody -TimeoutSec 180
    $sw.Stop()
    $d = $resp.diagnosis
    Write-Host ("diagnosis in {0:N1}s: status={1} severity={2} evidence={3} actions={4}" -f $sw.Elapsed.TotalSeconds, $d.status, $d.severity, @($d.evidence).Count, @($d.actions).Count)
    Write-Host ''
    Write-Host ("ROOT CAUSE: " + $d.root_cause)
    Write-Host ("SUGGESTION: " + $d.suggestion)
    Write-Host 'EVIDENCE (citations first):'
    @($d.evidence) | Select-Object -First 5 | ForEach-Object { Write-Host (" - " + $_.source + " | " + "$($_.detail)".Substring(0, [Math]::Min(140, "$($_.detail)".Length))) }
    Write-Host 'PROPOSED ACTIONS (approval required):'
    @($d.actions) | Select-Object -First 2 | ForEach-Object { Write-Host (" - " + $_.action + " [requires_approval=$($_.requires_approval)]") }
    Start-Sleep -Seconds $PauseSeconds
}
finally {
    Step 'cleanup'
    try { & kubectl delete -f $FaultManifest --ignore-not-found | Out-Null } catch { }
    if ($apiStarted -and $apiProc -and -not $apiProc.HasExited) {
        Write-Host 'stopping the API process started by this script'
        Stop-Process -Id $apiProc.Id -Force -ErrorAction SilentlyContinue
    }
    Write-Host 'done. Grafana: http://127.0.0.1:13000  (admin / aiops)'
}
