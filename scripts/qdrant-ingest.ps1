<#
.SYNOPSIS
  Build the real runbook corpus into the Qdrant collection (activation step).

.DESCRIPTION
  Task-4 (Tier 2 RAG). Chroma stays the default; this only builds the Qdrant
  copy so an operator can flip the Python RAG to Qdrant without waiting for
  ingestion. It NEVER deletes or modifies the Chroma index and does not restart
  the FastMCP server.

  Writes artifacts to .edap/rag/qdrant (manifest.json, chunks.jsonl) and the
  collection named by RAG_COLLECTION (default edap_runbooks) on Qdrant at
  RAG_QDRANT_URL (default http://127.0.0.1:6333).

  To activate for the FastMCP server afterwards:
    .env: RAG_VECTOR_STORE=qdrant  (RAG_PERSIST_DIR can stay at the legacy
          chroma default; the qdrant artifacts are redirected to .edap/rag/qdrant)
    restart the MCP server (it is still on Chroma unless restarted).

  Logs: logs/qdrant-ingest-<Tag>.log

.EXAMPLE
  ./scripts/qdrant-ingest.ps1
  ./scripts/qdrant-ingest.ps1 -StartCompose      # start the Compose qdrant service first
#>
param(
    [string]$Tag = "2026-12-19",
    [switch]$StartCompose,
    [string]$QdrantUrl = "http://127.0.0.1:6333"
)

$ErrorActionPreference = "Stop"
$repo = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
Set-Location $repo

$env:NO_PROXY = "127.0.0.1,localhost"
$env:TMP = Join-Path $repo "logs\tmp"
$env:TEMP = $env:TMP
$env:PIP_CACHE_DIR = Join-Path $repo "logs\pip-cache"
New-Item -ItemType Directory -Force -Path $env:TMP | Out-Null

if ($StartCompose) {
    Write-Host "==> docker compose up -d qdrant"
    & docker compose -f deploy/compose.yml up -d qdrant
    if ($LASTEXITCODE -ne 0) { throw "docker compose up -d qdrant failed" }
    Start-Sleep -Seconds 2
}

$ready = & curl.exe -s --max-time 5 "$QdrantUrl/readyz" 2>$null
if ($LASTEXITCODE -ne 0 -or "$ready".Trim() -ne "all shards are ready") {
    throw "Qdrant is not ready at $QdrantUrl (got '$ready'). Run: docker compose -f deploy/compose.yml up -d qdrant"
}

$python = Join-Path $repo ".venv\Scripts\python.exe"
if (-not (Test-Path $python)) { throw "project venv not found at $python" }

$log = Join-Path $repo "logs\qdrant-ingest-$Tag.log"
$env:RAG_VECTOR_STORE = "qdrant"
$env:RAG_QDRANT_URL = $QdrantUrl
# Keep the legacy .env value; paths.persist_dir() redirects qdrant artifacts
# from .edap/rag/chroma to .edap/rag/qdrant automatically.
Remove-Item Env:RAG_PERSIST_DIR -ErrorAction SilentlyContinue

Write-Host "==> build Qdrant index (collection from RAG_COLLECTION, default edap_runbooks)"
& $python -m edap.rag.ingest --backend qdrant 2>&1 | Tee-Object -FilePath $log
if ($LASTEXITCODE -ne 0) {
    Write-Host "FAILED; see $log" -ForegroundColor Red
    exit 1
}
Write-Host "OK; artifacts: .edap/rag/qdrant; log: $log"
