<#
.SYNOPSIS
  Convenience wrapper for bin\dlq-replay.exe (dead_letter inspection / replay).

.DESCRIPTION
  The tool is read-only unless -Requeue is given: without -Requeue it reads the
  dead_letter backlog and reports what it would publish (equivalent to
  -DryRun). -DryRun and -Requeue are mutually exclusive. Replayed events get a
  NEW event_id ("replay-<uuid>") and a new occurred_at (replay time, or
  -OccurredAt) so Redis idempotency/window markers from the original failure do
  not suppress the replay. The dead_letter topic is never modified or committed.
  The JSON summary is printed on stdout; per-record slog lines go to stderr.

  Build the binary first:
    go build -trimpath -o bin\dlq-replay.exe ./cmd/dlq-replay

.EXAMPLE
  # Inspect what would be replayed (no writes):
  pwsh -File scripts\dlq-replay.ps1 -DryRun -Limit 5

.EXAMPLE
  # Replay the whole dead_letter backlog into raw_events:
  pwsh -File scripts\dlq-replay.ps1 -Requeue

.EXAMPLE
  # Dedicated topic, pinned occurred_at (moves replay into a chosen window):
  pwsh -File scripts\dlq-replay.ps1 -DlqTopic reliability_dlq -RawTopic reliability_raw -Requeue -OccurredAt 2026-01-02T00:05:01Z
#>
[CmdletBinding()]
param(
    [string]$Brokers = "",
    [string]$DlqTopic = "",
    [string]$RawTopic = "",
    [switch]$DryRun,
    [switch]$Requeue,
    [int]$Limit = -1,
    [string]$OccurredAt = "",
    [string]$Repair = "",
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$ExtraArgs
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$exe = Join-Path $root "bin\dlq-replay.exe"
if (-not (Test-Path $exe)) {
    throw "bin\dlq-replay.exe not found. Build it with: go build -trimpath -o bin\dlq-replay.exe ./cmd/dlq-replay"
}

$argvList = @()
if ($Brokers) { $argvList += @("--brokers", $Brokers) }
if ($DlqTopic) { $argvList += @("--dlq-topic", $DlqTopic) }
if ($RawTopic) { $argvList += @("--raw-topic", $RawTopic) }
if ($DryRun) { $argvList += "--dry-run" }
if ($Requeue) { $argvList += "--requeue" }
if ($Limit -ge 0) { $argvList += @("--limit", "$Limit") }
if ($OccurredAt) { $argvList += @("--occurred-at", $OccurredAt) }
if ($Repair) { $argvList += @("--repair=$Repair") }
if ($ExtraArgs) { $argvList += $ExtraArgs }

$env:NO_PROXY = "127.0.0.1,localhost"
& $exe @argvList
exit $LASTEXITCODE
