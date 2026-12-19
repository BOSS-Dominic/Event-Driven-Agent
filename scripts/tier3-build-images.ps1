#requires -Version 5.1
<#
.SYNOPSIS
Build the EDAP Go + Python images and import them into both kind nodes (Tier 3).

.DESCRIPTION
Go services are built with the existing deploy/Dockerfile (one image per
SERVICE build arg); the Python image is built with deploy/python.Dockerfile and
the `python` directory as context (root .dockerignore excludes python/).

Environment notes (learned on the author's machine, 2026-12-18):
  * C: is nearly full: caches/temp go under logs\ (set below).
  * A 1.9 GB `.edap/` cache directory used to be sent in the build context;
    `.edap/` was added to .dockerignore so the context is ~1 MB.
  * BuildKit's `go mod download` is sensitive to the Go proxy: today
    `https://proxy.golang.org` was refused/timed out from build containers while
    `https://goproxy.cn` answered in <1s; the Dockerfile default uses '|' (fall
    back on any error), so a transient goproxy.cn error fell through to the
    unreachable proxy.golang.org. Default here is `https://goproxy.cn,direct`
    (comma = fall back only on 404/410). Override with -Goproxy if needed.
  * kind load docker-image failed with "content digest not found"; this script
    saves one tar and imports it with `docker cp` + `ctr images import`.
.PARAMETER Tag
Image tag (default tier3; must match deploy/helm/edap/values.yaml images.*.tag).
.PARAMETER Services
Go services to build (default: all six).
.PARAMETER SkipPython
Do not build edap-python.
.PARAMETER SkipLoad
Build only; do not touch the kind nodes.
.EXAMPLE
./scripts/tier3-build-images.ps1
#>
param(
    [string]$Tag = 'tier3',
    [string]$Cluster = 'aiops',
    [string[]]$Services = @('gateway', 'aggregator', 'lag-exporter', 'tool-service', 'executor', 'fault-http'),
    [string]$Goproxy = 'https://goproxy.cn,direct',
    [string]$PipIndexUrl = 'https://pypi.org/simple',
    [switch]$SkipPython,
    [switch]$SkipLoad
)

. (Join-Path $PSScriptRoot 'tier3-common.ps1')
$root = Get-RepoRoot
$logs = Join-Path $root 'logs\tier3'
$tmp = Join-Path $root 'logs\tmp'
$gocache = Join-Path $root 'logs\gocache'
New-Item -ItemType Directory -Force -Path $logs, $tmp, $gocache | Out-Null
$env:TMP = $tmp
$env:TEMP = $tmp
$env:GOCACHE = $gocache

$goImages = @()
foreach ($svc in $Services) {
    $image = "edap-$svc`:$Tag"
    $goImages += $image
    $log = Join-Path $logs "build-$svc.log"
    Write-Host "==> docker build $image (deploy/Dockerfile, SERVICE=$svc)"
    & docker build --progress=plain -f deploy/Dockerfile `
        --build-arg "SERVICE=$svc" --build-arg "GOPROXY=$Goproxy" `
        -t $image . *> $log
    if ($LASTEXITCODE -ne 0) { Write-Host "build failed; see $log"; Get-Content $log -Tail 25; throw "docker build $image failed" }
}

$allImages = @($goImages)
if (-not $SkipPython) {
    $pyImage = "edap-python`:$Tag"
    $pyLog = Join-Path $logs 'build-python.log'
    Write-Host "==> docker build $pyImage (deploy/python.Dockerfile, context=python/)"
    & docker build --progress=plain -f deploy/python.Dockerfile `
        --build-arg "PIP_INDEX_URL=$PipIndexUrl" `
        -t $pyImage python *> $pyLog
    if ($LASTEXITCODE -ne 0) { Write-Host "build failed; see $pyLog"; Get-Content $pyLog -Tail 25; throw "docker build $pyImage failed" }
    $allImages += $pyImage
}

if ($SkipLoad) { Write-Host 'SkipLoad set; images built locally.'; return }

$tar = Join-Path $logs 'edap-images.tar'
Write-Host "==> docker save $($allImages -join ', ') -> $tar"
& docker save @allImages -o $tar
if ($LASTEXITCODE -ne 0) { throw 'docker save failed' }
Import-TarIntoKindNodes -TarPath $tar -Cluster $Cluster

Write-Host "==> images present on each node (expect edap-*:$Tag)"
foreach ($node in (Get-KindNodes -Cluster $Cluster)) {
    $found = & docker exec $node ctr --namespace=k8s.io images ls -q | Select-String -Pattern 'edap-'
    Write-Host "--- $node ---"
    $found | ForEach-Object { $_.Line }
}
Write-Host 'Done. Next: scripts/tier3-install-keda.ps1 then scripts/tier3-deploy.ps1'
