# Start the isolated REAL-Kubernetes executor used for the P0-A closed-loop proof.
#
# It is deliberately separate from the normal stack:
#   - dedicated Kafka topic actions_real (and dead_letter_real), consumer group
#     executor-real  -> never consumes the live `actions` topic / `executor` group
#   - dedicated Postgres database edap_remediation -> never touches the main
#     `edap` database rows/audit
#   - dedicated HTTP/metrics ports :18071 / :9107 (normal executor is :18070/:9106)
# The normal Compose/kind executors keep running; nothing is stopped or restarted.
#
# Examples:
#   # ensure topics + database only (safe, idempotent)
#   powershell -File scripts/remediation/start_isolated_executor.ps1 -EnsureOnly
#
#   # start in the background (pid -> logs/remediation/executor.pid, log -> executor.log)
#   powershell -File scripts/remediation/start_isolated_executor.ps1 -Background -NotifyWebhook http://127.0.0.1:19096/webhook
#
#   # token-protected UI/auth instance on separate ports/topic/DB
#   powershell -File scripts/remediation/start_isolated_executor.ps1 -Background `
#       -HttpPort 18072 -MetricsPort 9108 -Topic actions_auth_real -Group executor-real-auth `
#       -Database edap_remediation_auth -ApiTokenFile logs/remediation/auth-test-token.txt
#
# The default backend is kubernetes here (that is the point of this script); the
# shipped application default remains simulated.
[CmdletBinding()]
param(
    [switch]$EnsureOnly,
    [switch]$Background,
    [switch]$Build,
    [string]$HttpPort = '18071',
    [string]$MetricsPort = '9107',
    [string]$Topic = 'actions_real',
    [string]$Group = 'executor-real',
    [string]$DlqTopic = 'dead_letter_real',
    [string]$Database = 'edap_remediation',
    [string]$ApiToken = '',
    [string]$ApiTokenFile = '',
    [string]$NotifyWebhook = '',
    [string]$Kubeconfig = '',
    [string]$PolicyPath = 'deploy/policies/remediation.rego',
    [string]$AllowedNamespaces = 'faults',
    [string]$VerifyTimeout = '60s',
    [string]$VerifyPollInterval = '250ms',
    [switch]$AutoApprove,
    [string]$KafkaBootstrap = 'localhost:29092'
)

$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
Set-Location $root
$logDir = Join-Path $root 'logs\remediation'
New-Item -ItemType Directory -Force -Path $logDir | Out-Null

# --- 1. Kafka topics (idempotent) -------------------------------------------
foreach ($t in @(@($Topic, 3), @($DlqTopic, 1))) {
    $name = $t[0]; $parts = $t[1]
    docker exec edap-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 `
        --create --if-not-exists --topic $name --partitions $parts --replication-factor 1 *> $null
    if ($LASTEXITCODE -ne 0) { throw "failed to ensure Kafka topic $name" }
    Write-Output "kafka topic ready: $name ($parts partition(s))"
}

# --- 2. Postgres database (idempotent) --------------------------------------
$exists = (docker exec edap-postgres psql -U edap -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname='$Database'").Trim()
if ($exists -ne '1') {
    docker exec edap-postgres psql -U edap -d postgres -c "CREATE DATABASE $Database" *> $null
    if ($LASTEXITCODE -ne 0) { throw "failed to create database $Database" }
    Write-Output "postgres database created: $Database"
} else {
    Write-Output "postgres database ready: $Database"
}

if ($EnsureOnly) {
    Write-Output 'EnsureOnly: topics/database ready; not starting the executor.'
    exit 0
}

# --- 3. Resolve token (never printed) ---------------------------------------
if ($ApiTokenFile) {
    if (-not (Test-Path $ApiTokenFile)) { throw "ApiTokenFile not found: $ApiTokenFile" }
    $ApiToken = (Get-Content $ApiTokenFile -Raw).Trim()
}

# --- 4. Build binary if needed ----------------------------------------------
$exe = Join-Path $root 'bin\executor-real.exe'
if ($Build -or -not (Test-Path $exe)) {
    $env:GOCACHE = 'I:\edap-go-cache\gocache'
    $env:GOMODCACHE = 'I:\edap-go-cache\gomodcache'
    $env:GOPROXY = 'https://goproxy.cn,direct'
    $env:PATH = "C:\Users\19223\AppData\Local\Programs\GoToolchain\Go\bin;$env:PATH"
    Write-Output 'building bin\executor-real.exe ...'
    & go build -trimpath -o $exe ./cmd/executor
    if ($LASTEXITCODE -ne 0) { throw 'go build failed' }
}

# --- 5. Environment ----------------------------------------------------------
$env:KAFKA_BOOTSTRAP = $KafkaBootstrap
$env:ACTIONS_TOPIC = $Topic
$env:GROUP_ID = $Group
$env:DLQ_TOPIC = $DlqTopic
$env:POSTGRES_DSN = "postgres://edap:edap@localhost:5433/${Database}?sslmode=disable"
$env:EXECUTOR_MIGRATIONS_DIR = 'deploy/postgres/migrations'
$env:HTTP_ADDR = ":$HttpPort"
$env:METRICS_ADDR = ":$MetricsPort"
$env:EXECUTOR_BACKEND = 'kubernetes'
$env:EXECUTOR_POLICY_PATH = $PolicyPath
$env:EXECUTOR_ALLOWED_NAMESPACES = $AllowedNamespaces
$env:EXECUTOR_VERIFY_TIMEOUT = $VerifyTimeout
$env:EXECUTOR_VERIFY_POLL_INTERVAL = $VerifyPollInterval
if ($AutoApprove) { $env:EXECUTOR_AUTO_APPROVE = 'true' } else { $env:EXECUTOR_AUTO_APPROVE = 'false' }
if ($ApiToken) { $env:EXECUTOR_API_TOKEN = $ApiToken } else { Remove-Item Env:EXECUTOR_API_TOKEN -ErrorAction SilentlyContinue }
if ($NotifyWebhook) { $env:EXECUTOR_NOTIFY_WEBHOOK_URL = $NotifyWebhook } else { Remove-Item Env:EXECUTOR_NOTIFY_WEBHOOK_URL -ErrorAction SilentlyContinue }
if ($Kubeconfig) { $env:KUBECONFIG = $Kubeconfig }

$pidFile = Join-Path $logDir ("executor" + $(if ($HttpPort -eq '18071') { '' } else { '-' + $HttpPort }) + '.pid')
$logFile = Join-Path $logDir ("executor" + $(if ($HttpPort -eq '18071') { '' } else { '-' + $HttpPort }) + '.log')
$errFile = Join-Path $logDir ("executor" + $(if ($HttpPort -eq '18071') { '' } else { '-' + $HttpPort }) + '.err.log')

if (-not $Background) {
    Write-Output "starting isolated real executor in the foreground: backend=kubernetes topic=$Topic group=$Group http=:$HttpPort metrics=:$MetricsPort db=$Database"
    & $exe
    exit $LASTEXITCODE
}

# --- 6. Background start + health wait --------------------------------------
$proc = Start-Process -FilePath $exe -WorkingDirectory $root -WindowStyle Hidden `
    -RedirectStandardOutput $logFile -RedirectStandardError $errFile -PassThru
$proc.Id | Set-Content $pidFile
Start-Sleep -Seconds 4
$health = $null
try { $health = (Invoke-WebRequest -UseBasicParsing -TimeoutSec 5 "http://127.0.0.1:${HttpPort}/healthz").Content } catch { }
if (-not $health) {
    Write-Output "executor did not become healthy; see $logFile and $errFile"
    Get-Content $logFile -ErrorAction SilentlyContinue | Select-Object -Last 10
    Get-Content $errFile -ErrorAction SilentlyContinue | Select-Object -Last 10
    exit 1
}
Write-Output "executor started pid=$($proc.Id) (pid file $pidFile)"
Write-Output "health: $health"
Write-Output "metrics: http://127.0.0.1:$MetricsPort/metrics"
Write-Output "console: http://127.0.0.1:$HttpPort/ui"
