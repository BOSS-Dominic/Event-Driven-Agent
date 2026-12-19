#requires -Version 5.1
<#
.SYNOPSIS
Fire and verify a Tier 3 Kafka runtime alert in the existing kind Prometheus /
Alertmanager (Tier 3).

.DESCRIPTION
Two drills, both non-destructive to Kafka itself:

  -Mode lag (default): temporarily cap the aggregator at 1 replica
      (patch ScaledObject min/max = 1), produce a large single-fingerprint
      burst, keep lag > 150 for >= 30s so KafkaConsumerGroupLagHigh fires, then
      restore min 0 / max 3 and watch the backlog drain at 3 replicas. This
      exercises the KEDA ScaledObject, kafka-exporter lag metric, the
      PrometheusRule and the Alertmanager grouping in one run.
  -Mode exporter-down: stop only the `edap-kafka-exporter` container for ~75s so
      KafkaExporterDown (up{job="kafka-exporter"} == 0 for 1m) fires, then start
      it again and watch the alert resolve. This is the deterministic,
      low-risk drill and does not touch the broker or any consumer.

Both modes port-forward Prometheus (:19090) and Alertmanager (:19093) if those
ports are not already forwarded, and print the firing state from both.

Note: Tier 3 alerts are routed to the `null` receiver on purpose -- the
Alertmanager webhook matcher only forwards *Fault alert names, so they appear
in Prometheus and Alertmanager but do NOT reach the gateway or create incidents.
That is expected and documented in docs/tier3.md.

.EXAMPLE
./scripts/tier3-alert-drill.ps1 -Mode exporter-down
.EXAMPLE
./scripts/tier3-alert-drill.ps1 -Mode lag -Count 12000
#>
param(
    [ValidateSet('lag', 'exporter-down')]
    [string]$Mode = 'lag',
    [int]$Count = 12000,
    [string]$Namespace = 'edap',
    [string]$Release = 'edap',
    [string]$KafkaContainer = 'edap-kafka',
    [string]$ExporterContainer = 'edap-kafka-exporter',
    [string]$KafkaGroup = 'aggregator-k8s',
    [string]$KafkaTopic = 'raw_events',
    [int]$PromPort = 19090,
    [int]$AmPort = 19093,
    [int]$MinReplicaCountAfter = 0,
    [int]$MaxReplicaCountAfter = 3,
    [int]$AlertTimeoutSeconds = 240,
    [string]$PythonExe = ''
)

. (Join-Path $PSScriptRoot 'tier3-common.ps1')
$root = Get-RepoRoot
Set-Location $root
$logs = Join-Path $root 'logs\tier3'
New-Item -ItemType Directory -Force -Path $logs | Out-Null
$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
$logFile = Join-Path $logs "alert-drill-$Mode-$stamp.log"

if (-not $PythonExe) {
    $venvPy = Join-Path $root '.venv\Scripts\python.exe'
    $PythonExe = if (Test-Path -LiteralPath $venvPy) { $venvPy } else { 'python' }
}

# --- port-forwards (started only when the local port is not already bound) ---
$startedForwards = @()
function Ensure-PortForward {
    param([int]$Port, [string]$Target)
    $existing = Get-NetTCPConnection -State Listen -LocalPort $Port -ErrorAction SilentlyContinue
    if ($existing) { return }
    $proc = Start-Process -FilePath 'kubectl' -ArgumentList @('-n', 'monitoring', 'port-forward', '--address', '127.0.0.1', $Target, "${Port}:$($Target.Split(':')[-1])") -PassThru -WindowStyle Hidden
    $script:startedForwards += $proc
    for ($i = 0; $i -lt 20; $i++) {
        Start-Sleep -Milliseconds 500
        if (Get-NetTCPConnection -State Listen -LocalPort $Port -ErrorAction SilentlyContinue) { return }
    }
    throw "port-forward to $Target on :$Port did not come up"
}

function Log([string]$msg) {
    $line = "[{0}] {1}" -f (Get-Date -Format 'HH:mm:ss'), $msg
    Write-Host $line
    try {
        Add-Content -LiteralPath $logFile -Value $line -Encoding utf8 -ErrorAction Stop
    } catch {
        # PS 5.1 Add-Content occasionally throws "Stream was not readable" on
        # this drive; fall back to a plain append so the evidence log stays whole.
        try { [System.IO.File]::AppendAllText($logFile, $line + [Environment]::NewLine) } catch { }
    }
}

function Get-PromAlertState([string]$name) {
    try {
        $r = Invoke-WebRequest -Uri "http://127.0.0.1:$PromPort/api/v1/alerts" -UseBasicParsing -TimeoutSec 5
        $alerts = ($r.Content | ConvertFrom-Json).data.alerts
        $matching = @($alerts | Where-Object { $_.labels.alertname -eq $name })
        if ($matching.Count -eq 0) { return 'none' }
        $states = @($matching | ForEach-Object { $_.state } | Sort-Object -Unique)
        return ($states -join ',')
    } catch {
        return 'error'
    }
}

function Get-AmAlertCount([string]$name) {
    try {
        $filter = [uri]::EscapeDataString("alertname=`"$name`"")
        $r = Invoke-WebRequest -Uri "http://127.0.0.1:$AmPort/api/v2/alerts?active=true&filter=$filter" -UseBasicParsing -TimeoutSec 5
        return @(($r.Content | ConvertFrom-Json)).Count
    } catch {
        return -1
    }
}

function Get-PromUp([string]$job) {
    try {
        $q = [uri]::EscapeDataString("up{job=`"$job`"}")
        $r = Invoke-WebRequest -Uri "http://127.0.0.1:$PromPort/api/v1/query?query=$q" -UseBasicParsing -TimeoutSec 5
        $res = ($r.Content | ConvertFrom-Json).data.result
        if (-not $res -or $res.Count -eq 0) { return -1 }
        return [int]$res[0].value[1]
    } catch {
        return -2
    }
}

function Get-Replicas {
    $v = & kubectl -n $Namespace get deploy "$Release-aggregator" -o jsonpath='{.status.replicas}' 2>$null
    if ($LASTEXITCODE -ne 0 -or -not $v) { return 0 }
    return [int]$v
}

function Get-AggregatorLag {
    try {
        $text = (Invoke-WebRequest -Uri 'http://127.0.0.1:9308/metrics' -UseBasicParsing -TimeoutSec 3).Content
    } catch {
        return -1
    }
    $sum = 0.0
    $found = $false
    foreach ($line in ($text -split "`n")) {
        if ($line -match '^kafka_consumergroup_lag\{.*consumergroup="' + [regex]::Escape($KafkaGroup) + '".*\}\s+([0-9.eE+-]+)') {
            $sum += [double]$matches[1]
            $found = $true
        }
    }
    if (-not $found) { return 0 }
    return [int][math]::Round($sum)
}

function Wait-AlertState {
    param([string]$Name, [string]$Want = 'firing', [int]$TimeoutSeconds = 150)
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        $state = Get-PromAlertState $Name
        $am = Get-AmAlertCount $Name
        Log "  alert $Name state=$state alertmanager_active=$am"
        if ($state -match $Want) { return $true }
        Start-Sleep -Seconds 5
    }
    return $false
}

try {
    Ensure-PortForward -Port $PromPort -Target 'svc/monitoring-kube-prometheus-prometheus:9090'
    Ensure-PortForward -Port $AmPort -Target 'svc/monitoring-kube-prometheus-alertmanager:9093'
    Log "mode=$Mode prom=:$PromPort alertmanager=:$AmPort log=$logFile"

    if ($Mode -eq 'exporter-down') {
        $alert = 'KafkaExporterDown'
        Log "stopping $ExporterContainer only (Kafka and consumers stay up)"
        & docker stop $ExporterContainer | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "docker stop $ExporterContainer failed (is the kafka-exporter Compose service running?)" }
        Log "up{job=`"kafka-exporter`"}=$(Get-PromUp 'kafka-exporter')"
        $fired = Wait-AlertState -Name $alert -Want 'firing' -TimeoutSeconds $AlertTimeoutSeconds
        if (-not $fired) { Log "RESULT: $alert did NOT fire within ${AlertTimeoutSeconds}s"; exit 1 }
        Log "RESULT: $alert is firing (Prometheus + Alertmanager active=$((Get-AmAlertCount $alert)))."
        Log "starting $ExporterContainer again to let the alert resolve"
        & docker start $ExporterContainer | Out-Null
        $resolved = Wait-AlertState -Name $alert -Want 'inactive|none' -TimeoutSeconds 150
        Log "up{job=`"kafka-exporter`"}=$(Get-PromUp 'kafka-exporter')"
        if ($resolved) { Log "RESULT: $alert resolved after the exporter came back." } else { Log "WARNING: $alert still present after 150s; check Prometheus/Alertmanager." }
        exit 0
    }

    # --- lag mode ----------------------------------------------------------
    $alert = 'KafkaConsumerGroupLagHigh'
    $orig = & kubectl -n $Namespace get scaledobject "$Release-aggregator" -o jsonpath='{.spec.minReplicaCount}/{.spec.maxReplicaCount}'
    Log "original ScaledObject min/max: $orig"
    Log "capping aggregator to 1 replica (min 1 / max 1) so lag stays above the 150/30s alert threshold"
    # PS 5.1 strips double quotes from native command args, so `kubectl patch -p
    # '{"spec":...}'` reaches the API server as invalid JSON. Use --patch-file.
    $patchCap = Join-Path $logs 'scaledobject-cap1.json'
    Set-Content -LiteralPath $patchCap -Value '{"spec":{"minReplicaCount":1,"maxReplicaCount":1}}' -Encoding ascii
    & kubectl -n $Namespace patch scaledobject "$Release-aggregator" --type merge --patch-file $patchCap | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'patch ScaledObject failed' }
    $patchRestore = Join-Path $logs 'scaledobject-restore.json'
    Set-Content -LiteralPath $patchRestore -Value "{`"spec`":{`"minReplicaCount`":$MinReplicaCountAfter,`"maxReplicaCount`":$MaxReplicaCountAfter}}" -Encoding ascii

    $deadline = (Get-Date).AddSeconds(120)
    while ((Get-Replicas) -lt 1 -and (Get-Date) -lt $deadline) { Start-Sleep -Seconds 4 }
    Log "replicas=$(Get-Replicas) lag=$(Get-AggregatorLag) before burst"

    Log "producing $Count events (single fingerprint) via scripts/tier3_lag_load.py"
    & $PythonExe (Join-Path $root 'scripts\tier3_lag_load.py') --count $Count --container $KafkaContainer --topic $KafkaTopic
    if ($LASTEXITCODE -ne 0) { throw 'lag load failed' }

    $fired = $false
    $deadline = (Get-Date).AddSeconds($AlertTimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        $state = Get-PromAlertState $alert
        $am = Get-AmAlertCount $alert
        Log "  replicas=$(Get-Replicas) lag=$(Get-AggregatorLag) alert=$state alertmanager_active=$am"
        if ($state -match 'firing') { $fired = $true; break }
        Start-Sleep -Seconds 5
    }
    if (-not $fired) {
        Log "RESULT: $alert did NOT fire within ${AlertTimeoutSeconds}s (lag=$(Get-AggregatorLag)); increase -Count or check the kafka-exporter scrape target."
    } else {
        Log "RESULT: $alert is firing (Prometheus + Alertmanager active=$((Get-AmAlertCount $alert)))."
    }

    Log "restoring ScaledObject min=$MinReplicaCountAfter max=$MaxReplicaCountAfter and observing the backlog drain"
    & kubectl -n $Namespace patch scaledobject "$Release-aggregator" --type merge --patch-file $patchRestore | Out-Null
    $peak = 0
    $backToZero = $false
    $deadline = (Get-Date).AddSeconds(180)
    while ((Get-Date) -lt $deadline) {
        $r = Get-Replicas
        if ($r -gt $peak) { $peak = $r }
        $state = Get-PromAlertState $alert
        Log "  replicas=$r lag=$(Get-AggregatorLag) alert=$state"
        if ($peak -ge 2 -and $r -eq 0) { $backToZero = $true; break }
        Start-Sleep -Seconds 5
    }
    Log "RESULT: peak replicas after restore=$peak; back to 0=$backToZero; $alert state=$(Get-PromAlertState $alert) (resolves once lag is 0 for the for:30s window + scrape)."
    if (-not $fired) { exit 1 }
    exit 0
}
finally {
    foreach ($p in $startedForwards) {
        if ($p -and -not $p.HasExited) { Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue }
    }
}
