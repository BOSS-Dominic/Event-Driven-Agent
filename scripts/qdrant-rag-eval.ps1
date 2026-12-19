<#
.SYNOPSIS
  Rebuild the RAG query set and run top-k tuning + Chroma/Qdrant retrieval parity.

.DESCRIPTION
  Task-4 (Tier 2 RAG). Runs with the project venv (.venv) so the local ONNX
  all-MiniLM-L6-v2 embeddings and both backends (chroma + qdrant-client) are
  available. Qdrant must be running (see scripts/qdrant-ingest.ps1 -StartCompose).

  Outputs:
    eval/ragas/queries_topk.json            (33 queries: 17 test + 16 agent)
    eval/ragas/samples.json                 (12 RAGAS samples, cited contexts)
    eval/results/topk-<Tag>.json / .md      (metrics + parity)
  Logs: logs/qdrant-rag-eval-<Tag>.log

.EXAMPLE
  ./scripts/qdrant-rag-eval.ps1
  ./scripts/qdrant-rag-eval.ps1 -SkipQdrant      # Chroma-only metrics
#>
param(
    [string]$Tag = "2026-12-19",
    [switch]$SkipQdrant,
    [switch]$SkipBuildDataset,
    [int]$Repeats = 3,
    [string]$QdrantUrl = "http://127.0.0.1:6333"
)

$ErrorActionPreference = "Stop"
$repo = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
Set-Location $repo

# Bypass the Windows system proxy for localhost and keep caches off C:.
$env:NO_PROXY = "127.0.0.1,localhost"
$env:TMP = Join-Path $repo "logs\tmp"
$env:TEMP = $env:TMP
$env:PIP_CACHE_DIR = Join-Path $repo "logs\pip-cache"
New-Item -ItemType Directory -Force -Path $env:TMP | Out-Null

$python = Join-Path $repo ".venv\Scripts\python.exe"
if (-not (Test-Path $python)) { throw "project venv not found at $python" }

if (-not $SkipQdrant) {
    $ready = & curl.exe -s --max-time 5 "$QdrantUrl/readyz" 2>$null
    if ($LASTEXITCODE -ne 0 -or "$ready".Trim() -ne "all shards are ready") {
        throw "Qdrant is not ready at $QdrantUrl (got '$ready'). Run: docker compose -f deploy/compose.yml up -d qdrant"
    }
    Write-Host "Qdrant ready at $QdrantUrl"
}

$log = Join-Path $repo "logs\qdrant-rag-eval-$Tag.log"
$failed = $false

if (-not $SkipBuildDataset) {
    Write-Host "==> build_dataset.py"
    & $python "eval\ragas\build_dataset.py" 2>&1 | Tee-Object -FilePath $log -Append
    if ($LASTEXITCODE -ne 0) { $failed = $true }
}

if (-not $failed) {
    $evalArgs = @(
        "eval\ragas\run_topk_parity.py",
        "--out-json", "eval\results\topk-$Tag.json",
        "--out-md", "eval\results\topk-$Tag.md",
        "--repeats", "$Repeats",
        "--qdrant-url", $QdrantUrl
    )
    if ($SkipQdrant) { $evalArgs += "--skip-qdrant" }
    Write-Host "==> run_topk_parity.py"
    & $python @evalArgs 2>&1 | Tee-Object -FilePath $log -Append
    if ($LASTEXITCODE -ne 0) { $failed = $true }
}

if ($failed) {
    Write-Host "FAILED; see $log" -ForegroundColor Red
    exit 1
}
Write-Host "OK; results: eval/results/topk-$Tag.json, eval/results/topk-$Tag.md; log: $log"
