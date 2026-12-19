#requires -Version 5.1
<#
.SYNOPSIS
Deploy the EDAP Tier 3 stack into kind: namespace, optional secrets from the
local .env, the Helm chart (Go + Python + KEDA ScaledObject + ServiceMonitors),
the Kafka runtime PrometheusRule and the Grafana dashboard ConfigMap.

.DESCRIPTION
Order of operations:
  1. create namespace `edap`;
  2. create/refresh Secret `edap-secrets` from the gitignored .env (TOOL_API_KEY
     and LLM_* only; values are never printed). Skip with -SkipSecret;
  3. (optional, -UpgradeMonitoring) helm upgrade the existing monitoring release
     with deploy/helm/kube-prometheus-stack-values.yaml, which only adds the
     kafka-exporter scrape target. This rolls Prometheus/Alertmanager, so it is
     opt-in and should be run when no alert-chain capture is in progress;
  4. apply alerts/tier3-kafka-runtime.yaml and the dashboard ConfigMap;
  5. helm upgrade --install the edap chart.

Prerequisites: Compose stack running with the KIND Kafka listener (compose.yml),
images imported into kind nodes (tier3-build-images.ps1), KEDA installed
(tier3-install-keda.ps1).

.EXAMPLE
./scripts/tier3-deploy.ps1
.EXAMPLE
# also update Prometheus scrape config (rolls Prometheus/Alertmanager):
./scripts/tier3-deploy.ps1 -UpgradeMonitoring
#>
param(
    [string]$Namespace = 'edap',
    [string]$Release = 'edap',
    [switch]$SkipSecret,
    [switch]$UpgradeMonitoring,
    [string]$MonitoringRelease = 'monitoring',
    [string]$MonitoringNamespace = 'monitoring',
    [string]$MonitoringChart = 'logs\charts\kube-prometheus-stack-96.8.1.tgz',
    [switch]$ApplyAlerts = $true,
    [switch]$ApplyDashboard = $true
)

. (Join-Path $PSScriptRoot 'tier3-common.ps1')
$root = Get-RepoRoot
Set-Location $root

Write-Host "==> namespace $Namespace"
& kubectl create namespace $Namespace --dry-run=client -o yaml | & kubectl apply -f -
if ($LASTEXITCODE -ne 0) { throw "create namespace $Namespace failed" }

if (-not $SkipSecret) {
    $envFile = Join-Path $root '.env'
    if (Test-Path -LiteralPath $envFile) {
        $wanted = @('TOOL_API_KEY', 'LLM_BASE_URL', 'LLM_API_KEY', 'LLM_MODEL', 'LLM_TEMPERATURE', 'LLM_TIMEOUT_SECONDS', 'LLM_MAX_RETRIES')
        $vals = @{}
        foreach ($line in Get-Content -LiteralPath $envFile) {
            if ($line -match '^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)$') {
                $k = $matches[1]
                if ($wanted -contains $k) {
                    $v = $matches[2].Trim()
                    if ($v.Length -ge 2 -and (($v.StartsWith('"') -and $v.EndsWith('"')) -or ($v.StartsWith("'") -and $v.EndsWith("'")))) {
                        $v = $v.Substring(1, $v.Length - 2)
                    }
                    $vals[$k] = $v
                }
            }
        }
        $secretArgs = @('-n', $Namespace, 'create', 'secret', 'generic', 'edap-secrets')
        foreach ($k in $wanted) {
            if ($vals.ContainsKey($k) -and $vals[$k]) { $secretArgs += "--from-literal=$k=$($vals[$k])" }
        }
        if ($secretArgs.Count -gt 5) {
            Write-Host "==> refreshing Secret edap-secrets (keys: $((@($wanted | Where-Object { $vals.ContainsKey($_) -and $vals[$_] })) -join ', '))"
            & kubectl @secretArgs --dry-run=client -o yaml | & kubectl apply -f -
            if ($LASTEXITCODE -ne 0) { throw 'create/apply secret failed' }
        } else {
            Write-Host '==> no LLM/TOOL keys in .env; skipping Secret (pods still start, /diagnose reports agent_ready=false)'
        }
    } else {
        Write-Host '==> no .env; skipping Secret'
    }
} else {
    Write-Host '==> SkipSecret set'
}

if ($UpgradeMonitoring) {
    $chartPath = Join-Path $root $MonitoringChart
    if (-not (Test-Path -LiteralPath $chartPath)) {
        throw "monitoring chart not found at $chartPath. Download kube-prometheus-stack-96.8.1.tgz into logs/charts first (see docs/kind-acceptance.md)."
    }
    Write-Host '==> WARNING: helm upgrade monitoring rolls Prometheus/Alertmanager. Only adds the kafka-exporter scrape target; values file keeps 9101-9105/18080 and the Alertmanager route unchanged.'
    & helm upgrade $MonitoringRelease $chartPath --namespace $MonitoringNamespace `
        -f (Join-Path $root 'deploy/helm/kube-prometheus-stack-values.yaml') --wait --timeout 10m
    if ($LASTEXITCODE -ne 0) { throw 'monitoring helm upgrade failed' }
}

if ($ApplyAlerts) {
    Write-Host '==> applying alerts/tier3-kafka-runtime.yaml'
    & kubectl apply -f (Join-Path $root 'alerts/tier3-kafka-runtime.yaml')
    if ($LASTEXITCODE -ne 0) { throw 'apply tier3 PrometheusRule failed' }
}

if ($ApplyDashboard) {
    Write-Host '==> applying Grafana dashboard ConfigMap'
    & kubectl apply -f (Join-Path $root 'deploy/grafana/edap-kafka-runtime-dashboard.yaml')
    if ($LASTEXITCODE -ne 0) { throw 'apply dashboard ConfigMap failed' }
}

# Keep the chart's bundled copy of the executor migrations in sync with the
# canonical deploy/postgres/migrations (the chart cannot reference files
# outside its own directory).
$migrationsSrc = Join-Path $root 'deploy\postgres\migrations'
$migrationsDst = Join-Path $root 'deploy\helm\edap\files\migrations'
if (Test-Path -LiteralPath $migrationsSrc) {
    New-Item -ItemType Directory -Force -Path $migrationsDst | Out-Null
    Copy-Item (Join-Path $migrationsSrc '*.sql') $migrationsDst -Force
    Write-Host "==> synced executor migrations -> $migrationsDst"
}

Write-Host '==> helm upgrade --install edap'
& helm upgrade --install $Release (Join-Path $root 'deploy/helm/edap') `
    --namespace $Namespace --create-namespace `
    -f (Join-Path $root 'deploy/helm/edap/values.yaml') --wait --timeout 5m
if ($LASTEXITCODE -ne 0) { throw 'edap helm install failed' }

Write-Host '==> state'
& kubectl -n $Namespace get pods -o wide
& kubectl -n $Namespace get svc,scaledobject,hpa,servicemonitor
Write-Host ''
Write-Host 'Useful next commands:'
Write-Host "  kubectl -n $Namespace logs deploy/$Release-aggregator --tail=50"
Write-Host "  kubectl -n $Namespace port-forward svc/$Release-mcp 18065:18065"
Write-Host "  kubectl -n $Namespace port-forward svc/$Release-agent-api 18066:18066"
Write-Host "  kubectl -n $Namespace port-forward svc/$Release-gateway 18000:18000"
Write-Host "  kubectl -n $Namespace port-forward svc/$Release-executor 18070:18070"
Write-Host 'Then: scripts/tier3-lag-drill.ps1 and scripts/tier3-alert-drill.ps1'
