<#
.SYNOPSIS
  Start or stop a standalone FastMCP instance with bearer auth and tracing.

.DESCRIPTION
  P1-G harness for the MCP hardening work. Starts the project venv's
  ``python -m edap.mcp_server`` on a dedicated port with:

    * MCP_AUTH_TOKEN set (so the HTTP endpoint enforces bearer auth),
    * OTEL_EXPORTER_OTLP_ENDPOINT / OTEL_SERVICE_NAME pointing at the host
      Tempo OTLP/gRPC port (unless -NoTracing),
    * NO_PROXY=127.0.0.1,localhost and TMP/TEMP under logs/tmp.

  The token is passed through the child process environment, never through the
  command line and never printed. If no token is supplied, a random test token
  is generated and written to ``logs/mcp/mcp-<port>.token`` (logs/ is
  gitignored) and only the path is printed.

  It refuses to start if the port is already listening. Use ``-Stop`` to stop
  the instance started from the pid file (never use this on the shared :18065
  instance unless you are the owner of that restart).

  NOTE: the shared :18065 restart and the agent API :18066 restart are
  coordinated with the root agent; this script is safe for test ports such as
  :18069. For :18065, stop the old process first (after root GO) and then run
  with -Port 18065 -TokenFile <file> -ServiceName edap-mcp.

.EXAMPLE
  .\scripts\mcp_start_auth_instance.ps1 -Port 18069
  .\scripts\mcp_start_auth_instance.ps1 -Port 18069 -TokenFile logs\mcp\mcp-18069.token
  .\scripts\mcp_start_auth_instance.ps1 -Port 18069 -Stop
#>
param(
    [int]$Port = 18069,
    [string]$Token = "",
    [string]$TokenFile = "",
    [string]$ServiceName = "edap-mcp-auth",
    [string]$OtelEndpoint = "http://127.0.0.1:4317",
    [string]$RepoRoot = "",
    [switch]$Stop,
    [switch]$NoAuth,
    [switch]$NoTracing,
    [int]$WaitSeconds = 25
)

$ErrorActionPreference = "Stop"
$repo = if ($RepoRoot) { (Resolve-Path -LiteralPath $RepoRoot).Path } else { (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "..")).Path }
$logDir = Join-Path $repo "logs\mcp"
New-Item -ItemType Directory -Force -Path $logDir | Out-Null
$pidFile = Join-Path $logDir "mcp-$Port.pid"
$outLog = Join-Path $logDir "mcp-$Port.out.log"
$errLog = Join-Path $logDir "mcp-$Port.err.log"
$generatedTokenFile = Join-Path $logDir "mcp-$Port.token"

if ($Stop) {
    if (-not (Test-Path -LiteralPath $pidFile)) {
        Write-Host "no pid file for port=$Port ($pidFile)"
        exit 0
    }
    $oldPid = [int]((Get-Content -LiteralPath $pidFile -Raw).Trim())
    $targets = New-Object System.Collections.Generic.List[int]
    if (Get-Process -Id $oldPid -ErrorAction SilentlyContinue) { $targets.Add($oldPid) }
    # The Windows venv python.exe redirects to the base interpreter as a child
    # process, so the actual listener can be a child of the recorded launcher
    # pid. Include the current listener owner (we only reach here when a pid
    # file exists, i.e. this script started the instance).
    foreach ($conn in (Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue)) {
        if ($conn.OwningProcess -and -not $targets.Contains([int]$conn.OwningProcess)) {
            $targets.Add([int]$conn.OwningProcess)
        }
    }
    if ($targets.Count -eq 0) {
        Write-Host "no running process for pid=$oldPid port=$Port"
    } else {
        foreach ($targetPid in $targets) {
            Stop-Process -Id $targetPid -Force -ErrorAction SilentlyContinue
        }
        Write-Host "stopped MCP pid(s)=$($targets -join ',') port=$Port"
    }
    Remove-Item -LiteralPath $pidFile -Force -ErrorAction SilentlyContinue
    exit 0
}

$listeners = Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue
if ($listeners) {
    $owners = ($listeners | Select-Object -ExpandProperty OwningProcess -Unique) -join ","
    throw "port $Port is already in use (pid $owners); stop it first or pick another port"
}

# Resolve the bearer token without printing it. -NoAuth deliberately starts
# the historical unauthenticated local mode (to prove the default-off path).
$tokenSource = ""
if ($NoAuth) {
    $tokenSource = "disabled (-NoAuth; unauthenticated local mode)"
} else {
    if ($Token) {
        $tokenSource = "caller-supplied -Token"
    } elseif ($TokenFile -and (Test-Path -LiteralPath $TokenFile)) {
        $Token = (Get-Content -LiteralPath $TokenFile -Raw).Trim()
        $tokenSource = "token file $TokenFile"
    } elseif ($env:MCP_AUTH_TOKEN) {
        $Token = $env:MCP_AUTH_TOKEN.Trim()
        $tokenSource = "environment MCP_AUTH_TOKEN"
    }
    if (-not $Token) {
        $bytes = New-Object byte[] 32
        $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
        try { $rng.GetBytes($bytes) } finally { $rng.Dispose() }
        $Token = [Convert]::ToBase64String($bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_')
        Set-Content -LiteralPath $generatedTokenFile -Value $Token -NoNewline -Encoding ascii
        $tokenSource = "generated test token -> $generatedTokenFile"
    }
    if ($Token.Length -lt 16) {
        Write-Warning "token is shorter than 16 characters; use a long random value outside tests"
    }
}

$python = Join-Path $repo ".venv\Scripts\python.exe"
if (-not (Test-Path -LiteralPath $python)) { throw "project venv not found at $python" }

$tmpDir = Join-Path $repo "logs\tmp"
New-Item -ItemType Directory -Force -Path $tmpDir | Out-Null
$env:NO_PROXY = "127.0.0.1,localhost"
$env:no_proxy = "127.0.0.1,localhost"
$env:MCP_HOST = "127.0.0.1"
$env:MCP_PORT = "$Port"
$env:MCP_TRANSPORT = "http"
if ($NoAuth) {
    # A whitespace-only value is treated as unset by edap.mcp_auth
    # (auth_token_from_env strips it), but it is still "present" for
    # python-dotenv's override=False, so load_env() does NOT pull the shared
    # token out of .env. This keeps auth off even when .env carries a token.
    # (An empty string is ignored by dotenv/Windows env blocks, so it would
    # not work as an override.)
    $env:MCP_AUTH_TOKEN = " "
} else {
    $env:MCP_AUTH_TOKEN = $Token
}
$env:TMP = $tmpDir
$env:TEMP = $tmpDir
if ($NoTracing) {
    Remove-Item Env:OTEL_EXPORTER_OTLP_ENDPOINT -ErrorAction SilentlyContinue
    Remove-Item Env:OTEL_EXPORTER_OTLP_TRACES_ENDPOINT -ErrorAction SilentlyContinue
} else {
    $env:OTEL_EXPORTER_OTLP_ENDPOINT = $OtelEndpoint
    $env:OTEL_SERVICE_NAME = $ServiceName
    $env:OTEL_EXPORTER_OTLP_INSECURE = "true"
}

$proc = Start-Process -FilePath $python -ArgumentList @("-m", "edap.mcp_server") `
    -WorkingDirectory $repo -PassThru -WindowStyle Hidden `
    -RedirectStandardOutput $outLog -RedirectStandardError $errLog

$deadline = (Get-Date).AddSeconds($WaitSeconds)
$up = $false
$listenerPid = $null
while ((Get-Date) -lt $deadline) {
    Start-Sleep -Milliseconds 500
    if ($proc.HasExited) { break }
    $conn = Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue | Select-Object -First 1
    if ($conn) {
        $up = $true
        $listenerPid = $conn.OwningProcess
        break
    }
}
if (-not $up) {
    Write-Host "MCP instance did not listen on 127.0.0.1:$Port within ${WaitSeconds}s (pid=$($proc.Id))"
    if (Test-Path -LiteralPath $errLog) {
        Write-Host "--- $errLog (tail) ---"
        Get-Content -LiteralPath $errLog -Tail 25
    }
    exit 1
}
# Record the real listener pid (the venv launcher can be a parent wrapper).
$recordPid = if ($listenerPid) { [int]$listenerPid } else { [int]$proc.Id }
Set-Content -LiteralPath $pidFile -Value $recordPid -Encoding ascii

$authMode = if ($NoAuth) { "disabled" } else { "bearer" }
Write-Host "started MCP pid=$recordPid port=$Port auth=$authMode token_source=$tokenSource"
if ($NoTracing) {
    Write-Host "tracing=disabled (OTEL_EXPORTER_OTLP_ENDPOINT not set for this instance)"
} else {
    Write-Host "tracing=on service=$ServiceName endpoint=$OtelEndpoint"
}
Write-Host "logs: $outLog | $errLog"
if ($NoAuth) {
    Write-Host "no token: MCP endpoint is unauthenticated (local mode)"
    Write-Host "smoke: .venv\Scripts\python.exe scripts/mcp_smoke.py --url http://127.0.0.1:$Port/mcp"
} else {
    if ($tokenSource -like "generated test token*") {
        Write-Host "token file: $generatedTokenFile"
    } elseif ($TokenFile -and (Test-Path -LiteralPath $TokenFile)) {
        Write-Host "token file: $TokenFile"
    } else {
        Write-Host "token: supplied by caller/environment (not printed)"
    }
    Write-Host "smoke: .venv\Scripts\python.exe scripts/mcp_smoke.py --url http://127.0.0.1:$Port/mcp --token-file <token-file>"
}
