<#
.SYNOPSIS
  Safe RAG index rebuild/activation with backup, health verification and
  one-command rollback (default Chroma; Qdrant supported for rebuild only).

.DESCRIPTION
  Task-10 (RAG productionization). The vector index is local (.edap/rag/*) and
  gitignored; the Markdown corpus is checked in. This script:

    1. (optional, -RestartMcp) stops the running FastMCP server on -McpPort so
       the Chroma SQLite index is not rebuilt under a live connection;
    2. backs up the previous index artifacts to
       .edap/rag/backups/<backend>-<chunks>chunks-<UTCstamp>/ (keep the backup
       until the new index has been verified in production);
    3. rebuilds the index for the current corpus with `python -m edap.rag.ingest`
       (Chroma: collection edap_runbooks at .edap/rag/chroma; Qdrant: collection
       edap_runbooks on RAG_QDRANT_URL, artifacts .edap/rag/qdrant);
    4. runs the freshness check (`edap.rag.health.index_status`, compares current
       corpus chunk ids, chunks.jsonl, manifest and live collection count);
       auto-restores the backup if the check fails;
    5. (optional, -RestartMcp) starts a NEW detached MCP server
       (scripts/rag_mcp_launch.ps1, logs/mcp-server.log) and probes it with
       scripts/rag_mcp_probe.py (tools + new-corpus citations + index status).

  Rollback for Chroma (backup artifacts include chroma.sqlite3):
    ./scripts/reindex_rag.ps1 -RollbackLatest -RestartMcp
    ./scripts/reindex_rag.ps1 -Rollback .edap/rag/backups/<name> -RestartMcp
  Qdrant rollback: artifacts are backed up, but the server-side collection is
  not; roll back by checking out the previous corpus snapshot and re-running
  `./scripts/qdrant-ingest.ps1` (or re-running this script with -Backend qdrant).

  Run from the repository root (the script resolves paths from its own location).
  Caches/temp stay on the repo volume; .env secrets are never printed.

.EXAMPLE
  ./scripts/reindex_rag.ps1 -RestartMcp
  ./scripts/reindex_rag.ps1 -Backend chroma -NoRestart
  ./scripts/reindex_rag.ps1 -RollbackLatest -RestartMcp
#>
param(
    [ValidateSet("chroma", "qdrant")][string]$Backend = "chroma",
    [switch]$RestartMcp,
    [switch]$RestartOnly,
    [switch]$NoRestart,
    [switch]$NoBackup,
    [string]$Rollback = "",
    [switch]$RollbackLatest,
    [int]$McpPort = 18065,
    [int]$WaitSeconds = 90,
    [string]$Tag = ""
)

$ErrorActionPreference = "Stop"
$repo = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
Set-Location -LiteralPath $repo

$env:NO_PROXY = "127.0.0.1,localhost"
$env:PYTHONIOENCODING = "utf-8"
$env:TMP = Join-Path $repo "logs\tmp"
$env:TEMP = $env:TMP
$env:PIP_CACHE_DIR = Join-Path $repo "logs\pip-cache"
New-Item -ItemType Directory -Force -Path $env:TMP | Out-Null
try { [Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false) } catch { }

$python = Join-Path $repo ".venv\Scripts\python.exe"
if (-not (Test-Path $python)) { throw "project venv not found at $python" }
$backupsRoot = Join-Path $repo ".edap\rag\backups"
$launcher = Join-Path $repo "scripts\rag_mcp_launch.ps1"
$probe = Join-Path $repo "scripts\rag_mcp_probe.py"
$stamp = (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmmssZ")
if (-not $Tag) { $Tag = $stamp }

function Get-DotEnvValue {
    param([string]$Key, [string]$Default = "")
    $envPath = Join-Path $repo ".env"
    if (-not (Test-Path -LiteralPath $envPath)) { return $Default }
    $line = Get-Content -LiteralPath $envPath -Encoding UTF8 |
        Where-Object { $_ -match ("^\s*" + [regex]::Escape($Key) + "\s*=") } |
        Select-Object -Last 1
    if (-not $line) { return $Default }
    return (($line -replace ("^\s*" + [regex]::Escape($Key) + "\s*=\s*"), "").Trim().Trim('"'))
}

function Get-PersistDir {
    # Mirrors edap.rag.paths.persist_dir() without round-tripping a non-ASCII
    # path through a child process stdout (encoding differs between shells).
    param([string]$Which)
    $raw = $env:RAG_PERSIST_DIR
    if (-not $raw) { $raw = Get-DotEnvValue -Key "RAG_PERSIST_DIR" -Default ".edap/rag/chroma" }
    if (-not [System.IO.Path]::IsPathRooted($raw)) { $raw = Join-Path $repo $raw }
    $full = [System.IO.Path]::GetFullPath($raw)
    $parent = Split-Path -Parent $full
    if ($Which -eq "qdrant" -and (Split-Path -Leaf $full) -eq "chroma" -and (Split-Path -Leaf $parent) -eq "rag") {
        $full = Join-Path $parent "qdrant"
    }
    return $full
}

function Get-IndexStatus {
    param([string]$Which)
    $json = & $python -c "import json; from edap.env import load_env; load_env(); from edap.rag.health import index_status; print(json.dumps(index_status(backend='$Which')))"
    if ($LASTEXITCODE -ne 0) { throw "index_status failed for $Which" }
    return ("$json" | ConvertFrom-Json)
}

function Stop-McpServer {
    param([int]$Port)
    $conns = @(Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue)
    if ($conns.Count -eq 0) {
        Write-Host "MCP: nothing listening on :$Port (already stopped)"
        return
    }
    $targets = New-Object System.Collections.Generic.List[int]
    foreach ($listener in ($conns | Select-Object -ExpandProperty OwningProcess -Unique)) {
        $current = [int]$listener
        for ($depth = 0; $depth -lt 5 -and $current -gt 0; $depth++) {
            $proc = Get-CimInstance Win32_Process -Filter "ProcessId=$current" -ErrorAction SilentlyContinue
            if (-not $proc) { break }
            $cmd = [string]$proc.CommandLine
            # Stop the listener and any ancestor that is part of the MCP server
            # invocation (venv launcher + the PowerShell/Tee wrapper). Never stop
            # an ancestor that is not running edap.mcp_server (e.g. the agent
            # harness or another teammate's process).
            if ($depth -eq 0 -or ($cmd -and $cmd -match 'edap\.mcp_server')) {
                if (-not $targets.Contains([int]$current)) { $targets.Add([int]$current) }
            }
            else { break }
            $current = [int]$proc.ParentProcessId
        }
    }
    foreach ($target in $targets) {
        Write-Host "MCP: stopping PID $target"
        Stop-Process -Id $target -Force -ErrorAction SilentlyContinue
    }
    $deadline = (Get-Date).AddSeconds(15)
    while ((Get-Date) -lt $deadline) {
        Start-Sleep -Milliseconds 300
        if (-not (Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue)) {
            Write-Host "MCP: port :$Port released"
            return
        }
    }
    throw "MCP port :$Port still busy after stopping PIDs $($targets -join ',')"
}

function Start-McpServer {
    param([int]$Port)
    $argLine = "-NoLogo -NoProfile -NonInteractive -ExecutionPolicy Bypass -File `"$launcher`" -Port $Port"
    $launcherProc = Start-Process -FilePath "powershell.exe" -ArgumentList $argLine -WindowStyle Hidden -WorkingDirectory $repo -PassThru
    Write-Host "MCP: started detached launcher PID $($launcherProc.Id) (log: logs\mcp-server.log)"
    $deadline = (Get-Date).AddSeconds($WaitSeconds)
    while ((Get-Date) -lt $deadline) {
        Start-Sleep -Milliseconds 500
        $conn = Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue | Select-Object -First 1
        if ($conn) {
            Write-Host "MCP: listening on :$Port (PID $($conn.OwningProcess))"
            return
        }
    }
    $logTail = ""
    $logPath = Join-Path $repo "logs\mcp-server.log"
    if (Test-Path $logPath) { $logTail = (Get-Content $logPath -Tail 15) -join "`n" }
    throw "MCP did not start listening on :$Port within $WaitSeconds s. Log tail:`n$logTail"
}

function Test-LiveMcp {
    param([int]$Port)
    Write-Host "==> probe live MCP :$Port (tools, search_runbook new-corpus citations, index status)"
    & $python $probe --port $Port --json
    if ($LASTEXITCODE -ne 0) { throw "live MCP probe failed on :$Port" }
}

function Copy-IndexArtifacts {
    param([string]$From, [string]$To)
    New-Item -ItemType Directory -Force -Path $To | Out-Null
    Get-ChildItem -LiteralPath $From -Force | ForEach-Object {
        Copy-Item -LiteralPath $_.FullName -Destination $To -Recurse -Force
    }
}

function Clear-IndexArtifacts {
    param([string]$Dir)
    if (-not (Test-Path -LiteralPath $Dir)) { return }
    Get-ChildItem -LiteralPath $Dir -Force | ForEach-Object {
        Remove-Item -LiteralPath $_.FullName -Recurse -Force
    }
}

$persist = Get-PersistDir $Backend
$resolvedPersist = (Resolve-Path -LiteralPath $persist).Path
$indexRoot = (Resolve-Path -LiteralPath (Join-Path $repo ".edap\rag")).Path
if (-not $resolvedPersist.StartsWith($indexRoot, [System.StringComparison]::OrdinalIgnoreCase)) {
    throw "refusing to modify persist dir outside .edap\rag: $resolvedPersist"
}
Write-Host "==> backend=$Backend persist=$resolvedPersist"

# ---------------------------------------------------------------------------
# Rollback mode
# ---------------------------------------------------------------------------
if ($Rollback -or $RollbackLatest) {
    $backupPath = $Rollback
    if ($RollbackLatest) {
        if (-not (Test-Path -LiteralPath $backupsRoot)) { throw "no backups under $backupsRoot" }
        $latest = Get-ChildItem -LiteralPath $backupsRoot -Directory |
            Where-Object { $_.Name -like "$Backend-*" } |
            Sort-Object Name -Descending | Select-Object -First 1
        if (-not $latest) { throw "no $Backend backups under $backupsRoot" }
        $backupPath = $latest.FullName
    }
    if (-not (Test-Path -LiteralPath $backupPath)) { throw "backup not found: $backupPath" }
    $resolvedBackup = (Resolve-Path -LiteralPath $backupPath).Path
    if (-not $resolvedBackup.StartsWith($indexRoot, [System.StringComparison]::OrdinalIgnoreCase)) {
        throw "refusing to roll back from outside .edap\rag: $resolvedBackup"
    }
    if (-not (Test-Path -LiteralPath (Join-Path $resolvedBackup "manifest.json"))) {
        throw "backup has no manifest.json: $resolvedBackup"
    }
    $restart = $RestartMcp -and (-not $NoRestart)
    if ($restart) { Stop-McpServer -Port $McpPort }
    Write-Host "==> rolling back $resolvedPersist from $resolvedBackup"
    Clear-IndexArtifacts -Dir $resolvedPersist
    Copy-IndexArtifacts -From $resolvedBackup -To $resolvedPersist
    $status = Get-IndexStatus $Backend
    Write-Host ("==> health after rollback: status={0} live={1} corpus={2} reasons={3}" -f $status.status, $status.live_count, $status.corpus_chunks, ($status.reasons -join '; '))
    if ($restart) { Start-McpServer -Port $McpPort; Test-LiveMcp -Port $McpPort }
    Write-Host "OK rollback complete from $resolvedBackup"
    exit 0
}

# ---------------------------------------------------------------------------
# Code-only restart mode (index untouched; e.g. after deploying new RAG code)
# ---------------------------------------------------------------------------
if ($RestartOnly) {
    Stop-McpServer -Port $McpPort
    Start-McpServer -Port $McpPort
    Test-LiveMcp -Port $McpPort
    Write-Host "OK MCP restarted on :$McpPort (index unchanged)"
    exit 0
}

# ---------------------------------------------------------------------------
# Backup + rebuild mode
# ---------------------------------------------------------------------------
$restart = $RestartMcp -and (-not $NoRestart)
$backupDir = $null
$previousManifest = $null
$manifestPath = Join-Path $resolvedPersist "manifest.json"
if (Test-Path -LiteralPath $manifestPath) {
    try { $previousManifest = Get-Content -LiteralPath $manifestPath -Raw | ConvertFrom-Json } catch { $previousManifest = $null }
}

if ($restart) { Stop-McpServer -Port $McpPort }

$before = $null
try { $before = Get-IndexStatus $Backend } catch { $before = $null }
if (-not $NoBackup -and (Test-Path -LiteralPath $resolvedPersist)) {
    $hasArtifacts = @(Get-ChildItem -LiteralPath $resolvedPersist -Force).Count -gt 0
    if ($hasArtifacts) {
        $oldChunks = if ($previousManifest) { $previousManifest.chunk_count } elseif ($before) { $before.live_count } else { "unknown" }
        $backupDir = Join-Path $backupsRoot ("{0}-{1}chunks-{2}" -f $Backend, $oldChunks, $Tag)
        New-Item -ItemType Directory -Force -Path $backupDir | Out-Null
        Copy-IndexArtifacts -From $resolvedPersist -To $backupDir
        Write-Host "==> backup: $backupDir (old chunks=$oldChunks)"
    }
}

try {
    Write-Host "==> rebuilding $Backend index from the current corpus"
    & $python -m edap.rag.ingest --backend $Backend
    if ($LASTEXITCODE -ne 0) { throw "edap.rag.ingest failed (exit $LASTEXITCODE)" }
    $status = Get-IndexStatus $Backend
    Write-Host ("==> health: status={0} stale={1} live={2} corpus={3} manifest={4} sources={5}" -f $status.status, $status.stale, $status.live_count, $status.corpus_chunks, $status.manifest_chunk_count, $status.manifest_sources)
    if ($status.status -ne "ok") {
        throw ("freshness check failed: status={0} reasons={1}" -f $status.status, ($status.reasons -join '; '))
    }
}
catch {
    Write-Host "!! build/verify failed: $($_.Exception.Message)" -ForegroundColor Red
    if ($backupDir -and (Test-Path -LiteralPath $backupDir)) {
        Write-Host "==> auto-rollback from $backupDir"
        Clear-IndexArtifacts -Dir $resolvedPersist
        Copy-IndexArtifacts -From $backupDir -To $resolvedPersist
        if ($restart) { Start-McpServer -Port $McpPort }
        Write-Host "restored previous index; MCP restarted=$restart"
    }
    throw
}

if ($restart) {
    Start-McpServer -Port $McpPort
    Test-LiveMcp -Port $McpPort
}
else {
    Write-Host "NOTE: MCP was not restarted; run scripts/reindex_rag.ps1 -RestartMcp (or restart your MCP server) to serve the new index."
}
Write-Host ("OK reindex complete: backend={0} chunks={1} backup={2}" -f $Backend, $status.live_count, $backupDir)
