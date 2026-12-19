# Clean up the P0-A remediation drill resources.
#
# Safe defaults: deletes ONLY the drill Deployments (scale-test, rollback-test,
# auth-test, verify-fail-test) in the faults namespace. `pending-cpu` is left
# untouched unless -IncludePendingCPU is passed (the real-agent chain and root
# verification depend on it). `-WhatIf` prints what would be deleted.
#
# Optional switches:
#   -IncludePendingCPU   also delete faults/pending-cpu
#   -StopExecutors       stop the isolated executors/sink recorded in logs/remediation/*.pid
#   -DeleteKafkaTopics   delete actions_real, actions_auth_real, dead_letter_real
#   -DropDatabases       drop edap_remediation, edap_remediation_auth
#   -RemoveRBAC          delete the executor SA/Role/RoleBinding/policy ConfigMap
#                        applied from logs/remediation/helm/executor-rbac.yaml
#
# The normal stack (Compose/kind executor, Kafka, Postgres, monitoring) is never
# touched.
[CmdletBinding(SupportsShouldProcess = $true)]
param(
    [switch]$IncludePendingCPU,
    [switch]$StopExecutors,
    [switch]$DeleteKafkaTopics,
    [switch]$DropDatabases,
    [switch]$RemoveRBAC
)

$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
Set-Location $root
$logDir = Join-Path $root 'logs\remediation'

$drillDeployments = @('scale-test', 'rollback-test', 'auth-test', 'verify-fail-test')
if ($IncludePendingCPU) { $drillDeployments += 'pending-cpu' }

foreach ($d in $drillDeployments) {
    $exists = kubectl get deployment $d -n faults --ignore-not-found -o name 2>$null
    if (-not $exists) { Write-Output "skip (not found): faults/$d"; continue }
    if ($PSCmdlet.ShouldProcess("faults/$d", 'delete deployment')) {
        kubectl delete deployment $d -n faults --ignore-not-found --wait=true | Out-Null
        Write-Output "deleted: faults/$d"
    }
}

if ($StopExecutors) {
    foreach ($pf in @('executor.pid', 'executor-18072.pid', 'notify-sink.pid')) {
        $p = Join-Path $logDir $pf
        if (-not (Test-Path $p)) { continue }
        $procId = (Get-Content $p -Raw).Trim()
        if ($procId -match '^\d+$' -and (Get-Process -Id ([int]$procId) -ErrorAction SilentlyContinue)) {
            if ($PSCmdlet.ShouldProcess("pid $procId ($pf)", 'stop process')) {
                Stop-Process -Id ([int]$procId) -Force
                Write-Output "stopped: pid $procId ($pf)"
            }
        }
    }
}

if ($DeleteKafkaTopics) {
    foreach ($t in @('actions_real', 'actions_auth_real', 'dead_letter_real')) {
        if ($PSCmdlet.ShouldProcess("kafka topic $t", 'delete')) {
            docker exec edap-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $t *> $null
            Write-Output "deleted kafka topic: $t"
        }
    }
}

if ($DropDatabases) {
    foreach ($db in @('edap_remediation', 'edap_remediation_auth')) {
        if ($PSCmdlet.ShouldProcess("postgres database $db", 'drop')) {
            docker exec edap-postgres psql -U edap -d postgres -c "DROP DATABASE IF EXISTS $db WITH (FORCE)" *> $null
            Write-Output "dropped postgres database: $db"
        }
    }
}

if ($RemoveRBAC) {
    if ($PSCmdlet.ShouldProcess('executor RBAC/policy ConfigMap', 'delete')) {
        kubectl delete -f (Join-Path $logDir 'helm\executor-rbac.yaml') --ignore-not-found 2>$null | Out-Null
        Write-Output 'deleted executor RBAC + policy ConfigMap (from logs/remediation/helm/executor-rbac.yaml)'
    }
}

Write-Output 'cleanup complete. Evidence under logs/remediation was not modified.'
