<#
.SYNOPSIS
  Foreground launcher for the FastMCP server used by scripts/reindex_rag.ps1.

.DESCRIPTION
  Loads repo env (.env is loaded by edap.mcp_server itself), bypasses the
  Windows proxy for localhost, runs the project venv MCP server and tees its
  output to logs/mcp-server.log. reindex_rag.ps1 starts this detached with
  Start-Process -WindowStyle Hidden so the MCP server keeps running after the
  reindex command returns. Can also be run directly.

  Do not start a second instance on an already-bound port.
#>
param(
    [int]$Port = 0
)

$ErrorActionPreference = "Continue"
$repo = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
Set-Location -LiteralPath $repo

$env:NO_PROXY = "127.0.0.1,localhost"
if ($Port -gt 0) { $env:MCP_PORT = "$Port" }
$env:TMP = Join-Path $repo "logs\tmp"
$env:TEMP = $env:TMP
New-Item -ItemType Directory -Force -Path $env:TMP | Out-Null
$logDir = Join-Path $repo "logs"
New-Item -ItemType Directory -Force -Path $logDir | Out-Null

$python = Join-Path $repo ".venv\Scripts\python.exe"
if (-not (Test-Path $python)) { throw "project venv not found at $python" }

& $python -m edap.mcp_server 2>&1 | Tee-Object -FilePath (Join-Path $logDir "mcp-server.log")
