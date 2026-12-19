<#
.SYNOPSIS
  Run the EDAP reliability suite (isolated dedicated topics/groups/Redis prefix).

.DESCRIPTION
  PowerShell entry point for scripts/reliability/run_reliability.py. It sets the
  Go toolchain PATH and points GOCACHE/TMP/TEMP at logs\tmp (on I:) so the
  nearly-full C: drive is not used, then runs the suite with the repo venv.

  The suite uses dedicated topics reliability_raw / reliability_incidents /
  reliability_dlq, dedicated groups reliability-agg-kill / -dup / -replay /
  -dlq, Redis prefix edap-reliability and its own bin\aggregator.exe on
  metrics :9122 (9121 is redis-exporter in this environment; 9102 is the live
  aggregator). The live aggregator group and live topics are only inspected.

  Evidence is written to logs\reliability\<run-id>\ (gitignored). The suite
  cleans up its dedicated topics/groups/Redis keys by default.

.EXAMPLE
  pwsh -File scripts\reliability\run.ps1

.EXAMPLE
  pwsh -File scripts\reliability\run.ps1 -SkipBuild -Only b,d -MetricsPort 9123
#>
[CmdletBinding()]
param(
    [string]$Python = "",
    [switch]$SkipBuild,
    [switch]$NoCleanup,
    [int]$MetricsPort = 0,
    [string]$Only = "",
    [string]$RunId = "",
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$ExtraArgs
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
Set-Location $root

if (-not $Python) { $Python = Join-Path $root ".venv\Scripts\python.exe" }
if (-not (Test-Path $Python)) {
    throw "Python venv interpreter not found at $Python. Pass -Python <path> or create .venv."
}

# Go 1.27 toolchain used for this project; keep build cache/temp under logs\.
$goBin = "C:\Users\19223\AppData\Local\Programs\GoToolchain\Go\bin"
if (Test-Path $goBin) { $env:PATH = "$goBin;$env:PATH" }
$tmp = Join-Path $root "logs\tmp"
New-Item -ItemType Directory -Force -Path $tmp, (Join-Path $tmp "gocache") | Out-Null
$env:GOCACHE = Join-Path $tmp "gocache"
$env:TMP = $tmp
$env:TEMP = $tmp
$env:NO_PROXY = "127.0.0.1,localhost"

$argvList = @((Join-Path $root "scripts\reliability\run_reliability.py"))
if ($SkipBuild) { $argvList += "--skip-build" }
if ($NoCleanup) { $argvList += "--no-cleanup" }
if ($MetricsPort -gt 0) { $argvList += @("--metrics-port", "$MetricsPort") }
if ($Only) { $argvList += @("--only", $Only) }
if ($RunId) { $argvList += @("--run-id", $RunId) }
if ($ExtraArgs) { $argvList += $ExtraArgs }

& $Python @argvList
exit $LASTEXITCODE
