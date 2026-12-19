#requires -Version 5.1
<#
.SYNOPSIS
KEDA scale-up / scale-down drill for the kind aggregator (Tier 3).

.DESCRIPTION
Preconditions:
  * Compose stack up with the KIND Kafka listener and kafka-exporter
    (deploy/compose.yml; docker compose up -d kafka-exporter after the listener edit);
  * KEDA installed, edap chart deployed (ScaledObject edap-aggregator, min 0, max 3,
    lagThreshold 100, activationLagThreshold 50, group aggregator-k8s);
  * the aggregator is idle at 0 replicas.

What it does:
  1. waits for the aggregator to be at 0 replicas (scales to 0 if KEDA has not
     settled yet);
  2. resets the `aggregator-k8s` group's offsets to latest (this is why the
     aggregator must have no members) so the burst starts from lag 0;
  3. produces `-Count` schema-valid raw_events with ONE fingerprint, so the
     aggregator emits at most one incident (no LLM/AI cost);
  4. samples deployment replicas, HPA desired replicas and kafka-exporter lag
     until replicas peak and return to 0, and writes the timeline to
     logs/tier3/keda-drill-<timestamp>.log.

Expected: 0 -> 3 replicas (ceil(lag/100) capped by maxReplicaCount and the 3
partitions), drain to lag 0, then back to 0 after cooldownPeriod (30s).

.EXAMPLE
./scripts/tier3-lag-drill.ps1
#>
param(
    [int]$Count = 600,
    [string]$Namespace = 'edap',
    [string]$Release = 'edap',
    [string]$Cluster = 'aiops',
    [string]$KafkaContainer = 'edap-kafka',
    [string]$KafkaGroup = 'aggregator-k8s',
    [string]$KafkaTopic = 'raw_events',
    [int]$MaxWaitSeconds = 210,
    [string]$PythonExe = '',
    [string]$ExporterUrl = 'http://127.0.0.1:9308/metrics'
)

. (Join-Path $PSScriptRoot 'tier3-common.ps1')
$root = Get-RepoRoot
Set-Location $root
$logs = Join-Path $root 'logs\tier3'
New-Item -ItemType Directory -Force -Path $logs | Out-Null
$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
$logFile = Join-Path $logs "keda-drill-$stamp.log"

if (-not $PythonExe) {
    $venvPy = Join-Path $root '.venv\Scripts\python.exe'
    $PythonExe = if (Test-Path -LiteralPath $venvPy) { $venvPy } else { 'python' }
}

function Get-Replicas {
    $v = & kubectl -n $Namespace get deploy "$Release-aggregator" -o jsonpath='{.status.replicas}' 2>$null
    if ($LASTEXITCODE -ne 0 -or -not $v) { return 0 }
    return [int]$v
}

function Get-HpaState {
    $hpa = & kubectl -n $Namespace get hpa "keda-hpa-$Release-aggregator" -o jsonpath='{.status.currentReplicas}/{.status.desiredReplicas}' 2>$null
    if ($LASTEXITCODE -ne 0 -or -not $hpa) { return '-' }
    return [string]$hpa
}

function Get-AggregatorLag {
    try {
        $text = (Invoke-WebRequest -Uri $ExporterUrl -UseBasicParsing -TimeoutSec 3).Content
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

function Log([string]$msg) {
    $line = "[{0}] {1}" -f (Get-Date -Format 'HH:mm:ss'), $msg
    Write-Host $line
    Add-Content -LiteralPath $logFile -Value $line -Encoding utf8
}

Log "KEDA lag drill: count=$Count group=$KafkaGroup topic=$KafkaTopic"

# 1. idle at 0 replicas
$deadline = (Get-Date).AddSeconds(90)
while ((Get-Replicas) -gt 0 -and (Get-Date) -lt $deadline) {
    Log "waiting for aggregator to settle at 0 replicas (now $(Get-Replicas))"
    Start-Sleep -Seconds 5
}
if ((Get-Replicas) -gt 0) {
    Log 'aggregator still >0 after 90s; scaling to 0 so offsets can be reset (KEDA minReplicaCount=0, lag should be 0)'
    & kubectl -n $Namespace scale deploy "$Release-aggregator" --replicas=0 | Out-Null
    Start-Sleep -Seconds 8
}
Log "baseline replicas=$(Get-Replicas) hpa=$(Get-HpaState) lag=$(Get-AggregatorLag)"

# 2. reset group offsets to latest (retry while the old consumer leaves the group)
$resetOk = $false
for ($attempt = 1; $attempt -le 4 -and -not $resetOk; $attempt++) {
    $out = & docker exec $KafkaContainer /opt/kafka/bin/kafka-consumer-groups.sh `
        --bootstrap-server kafka:9092 --group $KafkaGroup --topic $KafkaTopic `
        --reset-offsets --to-latest --execute 2>&1
    $text = ($out | Out-String)
    if ($LASTEXITCODE -eq 0 -and $text -notmatch 'not empty|Error|Exception') {
        $resetOk = $true
        Log ("offsets reset to latest: " + (($text -split "`n" | Where-Object { $_ -match $KafkaTopic }) -join ' | '))
    } else {
        Log "offset reset attempt $attempt failed: $(($text -split "`n" | Select-Object -Last 2) -join ' ')"
        Start-Sleep -Seconds 8
    }
}
if (-not $resetOk) { Log 'WARNING: could not reset offsets to latest; lag may include older records.' }
Log "after reset: lag=$(Get-AggregatorLag)"

# 3. produce the burst
Log "producing $Count events via scripts/tier3_lag_load.py"
& $PythonExe (Join-Path $root 'scripts\tier3_lag_load.py') --count $Count --container $KafkaContainer --topic $KafkaTopic
if ($LASTEXITCODE -ne 0) { throw 'lag load failed' }
$producedAt = Get-Date
Log "produced; lag=$(Get-AggregatorLag)"

# 4. sample until peak reached and replicas back to 0
$start = Get-Date
$peak = 0
$peakAt = $null
$backToZeroAt = $null
$samples = @()
while (((Get-Date) - $start).TotalSeconds -lt $MaxWaitSeconds) {
    $replicas = Get-Replicas
    $hpa = Get-HpaState
    $lag = Get-AggregatorLag
    $t = [int]((Get-Date) - $start).TotalSeconds
    $row = "t+{0,3}s replicas={1} hpa={2} lag={3}" -f $t, $replicas, $hpa, $lag
    $samples += $row
    Log $row
    if ($replicas -gt $peak) { $peak = $replicas; $peakAt = Get-Date }
    if ($peak -gt 0 -and $replicas -eq 0 -and -not $backToZeroAt) {
        $backToZeroAt = Get-Date
        # one extra sample after settling, then stop
        Start-Sleep -Seconds 4
        Log ("settled: replicas={0} hpa={1} lag={2}" -f (Get-Replicas), (Get-HpaState), (Get-AggregatorLag))
        break
    }
    if ($peak -ge 2 -and $backToZeroAt) { break }
    Start-Sleep -Seconds 4
}

$summary = @()
$summary += "file: $logFile"
$summary += "count: $Count"
$summary += "peak replicas: $peak"
if ($peakAt) { $summary += ("time to peak: {0:N0}s" -f ($peakAt - $start).TotalSeconds) }
if ($backToZeroAt) { $summary += ("time back to 0: {0:N0}s" -f ($backToZeroAt - $start).TotalSeconds) } else { $summary += 'time back to 0: NOT OBSERVED within MaxWaitSeconds' }
$summary += ("samples: {0}" -f $samples.Count)
$summary | ForEach-Object { Log $_ }
Log "timeline saved to $logFile"
if ($peak -lt 2) {
    Log 'RESULT: scale-up NOT observed (peak < 2). Check KEDA operator logs, ScaledObject status and Kafka reachability from the keda namespace.'
    exit 1
}
Log 'RESULT: scale-up observed.'
if (-not $backToZeroAt) {
    Log 'RESULT: scale-down to 0 NOT observed within the window; extend -MaxWaitSeconds or check cooldown/HPA behaviour.'
    exit 2
}
Log 'RESULT: scale-up and scale-down to 0 observed.'
