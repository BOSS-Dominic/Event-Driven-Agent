<#
.SYNOPSIS
  Run the real RAGAS metric subset over the 12 RAG-on E2 samples.

.DESCRIPTION
  Task-4 (Tier 2 RAG). Uses an isolated venv at logs/ragas-venv so the project
  .venv (used by the running FastMCP server) is never modified. The venv holds
  ragas==0.4.4 + its dependencies; the local ONNX embedding model is loaded from
  the project .venv site-packages for answer relevancy. Judge = DeepSeek
  deepseek-chat via the OpenAI-compatible endpoint in .env (the key is never
  printed).

  -Bootstrap creates logs/ragas-venv and installs ragas from the Tencent PyPI
  mirror (what worked on 2026-12-19; ~2 min).
  -RebuildSamples re-runs eval/ragas/build_dataset.py with the project venv first.

  Outputs: eval/results/ragas-<Tag>/{results.json,summary.md,judge_config.json,samples.json}
  Log:     logs/ragas-subset-<Tag>.log

.EXAMPLE
  ./scripts/ragas-subset.ps1
  ./scripts/ragas-subset.ps1 -Bootstrap -RebuildSamples
#>
param(
    [string]$Tag = "2026-12-19",
    [switch]$Bootstrap,
    [switch]$RebuildSamples,
    [int]$Concurrency = 4,
    [int]$Limit = 0
)

$ErrorActionPreference = "Stop"
$repo = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
Set-Location $repo

$env:NO_PROXY = "127.0.0.1,localhost"
# Disable RAGAS anonymous usage telemetry: its analytics POST to
# t.explodinggradients.com hangs on this network inside agenerate().
$env:RAGAS_DO_NOT_TRACK = "true"
$env:TMP = Join-Path $repo "logs\tmp"
$env:TEMP = $env:TMP
$env:PIP_CACHE_DIR = Join-Path $repo "logs\pip-cache"
New-Item -ItemType Directory -Force -Path $env:TMP | Out-Null

$venv = Join-Path $repo "logs\ragas-venv"
$ragasPython = Join-Path $venv "Scripts\python.exe"
$projectPython = Join-Path $repo ".venv\Scripts\python.exe"

if ($Bootstrap -or -not (Test-Path $ragasPython)) {
    $basePython = "D:\Psoft\Python3.10\python.exe"
    if (-not (Test-Path $basePython)) {
        $basePython = (Get-Command python -ErrorAction SilentlyContinue).Source
    }
    if (-not $basePython) { throw "cannot find a base Python 3.10 to create the RAGAS venv" }
    Write-Host "==> creating isolated RAGAS venv at $venv"
    & $basePython -m venv $venv
    if ($LASTEXITCODE -ne 0) { throw "venv creation failed" }
    Write-Host "==> pip install ragas (Tencent PyPI mirror; logs/ragas-install.log)"
    & $ragasPython -m pip install --index-url https://mirrors.cloud.tencent.com/pypi/simple ragas 2>&1 |
        Tee-Object -FilePath (Join-Path $repo "logs\ragas-install.log") | Select-Object -Last 3
    if ($LASTEXITCODE -ne 0) { throw "ragas install failed; see logs/ragas-install.log" }
}

if ($RebuildSamples) {
    Write-Host "==> rebuild samples with project venv"
    & $projectPython "eval\ragas\build_dataset.py"
    if ($LASTEXITCODE -ne 0) { throw "build_dataset.py failed" }
}

$log = Join-Path $repo "logs\ragas-subset-$Tag.log"
$runArgs = @("eval\ragas\run_ragas.py", "--tag", $Tag, "--concurrency", "$Concurrency")
if ($Limit -gt 0) { $runArgs += @("--limit", "$Limit") }
Write-Host "==> run_ragas.py (real ragas, isolated venv)"
& $ragasPython @runArgs 2>&1 | Tee-Object -FilePath $log
if ($LASTEXITCODE -ne 0) {
    Write-Host "FAILED; see $log" -ForegroundColor Red
    exit 1
}
Write-Host "OK; results: eval/results/ragas-$Tag/; log: $log"
