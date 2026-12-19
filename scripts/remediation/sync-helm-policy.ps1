# Sync deploy/policies/remediation.rego into the Helm chart's files/ directory.
#
# The chart is self-contained (helm template/install reads files from inside the
# chart), so the canonical policy is copied to
# deploy/helm/edap/files/policies/remediation.rego. This mirrors how the
# Postgres migrations are copied into the chart for the migrations ConfigMap.
# Run before `helm template`/`helm upgrade` when the policy changes; the
# remediation evidence flow calls it automatically.
[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$src = Join-Path $root 'deploy\policies\remediation.rego'
$dstDir = Join-Path $root 'deploy\helm\edap\files\policies'
$dst = Join-Path $dstDir 'remediation.rego'

if (-not (Test-Path $src)) { throw "policy source not found: $src" }
New-Item -ItemType Directory -Force -Path $dstDir | Out-Null
Copy-Item -Force $src $dst
$srcHash = (Get-FileHash $src -Algorithm SHA256).Hash
$dstHash = (Get-FileHash $dst -Algorithm SHA256).Hash
if ($srcHash -ne $dstHash) { throw "policy copy hash mismatch: $srcHash vs $dstHash" }
Write-Output "synced deploy/policies/remediation.rego -> deploy/helm/edap/files/policies/remediation.rego (sha256 $($srcHash.Substring(0,16))...)"
