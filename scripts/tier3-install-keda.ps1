#requires -Version 5.1
<#
.SYNOPSIS
Install KEDA into the kind `aiops` cluster from a locally downloaded chart
(Tier 3), with the three KEDA images imported into both kind nodes.

.DESCRIPTION
`helm repo add kedacore https://kedacore.github.io/charts` timed out reading the
index in this environment, so the chart is downloaded as a tgz:
  https://kedacore.github.io/charts/keda-<version>.tgz  -> logs/tier3/
(the index itself is readable via Invoke-WebRequest; only `helm repo` stalled.)

Two image paths:

  default      docker pull ghcr.io/kedacore/<image>:<version> -> docker save ->
               docker cp /var/tmp -> ctr images import on each node.
               This goes through Docker Desktop's registry proxy. It worked when
               the Windows system proxy was healthy; on 2026-12-19 it stalled
               indefinitely (the daemon reachable but no progress for 10+ min).
  -ViaCrane    Pull with `crane` inside a golang container (direct egress),
               from -CraneMirror (default ghcr.nju.edu.cn, which completed the
               operator image in <80s while ghcr.io direct was ~40 KB/s).
               Tars are imported into each node and retagged from the mirror
               name to ghcr.io/kedacore/<image>:<version>, so the chart values
               and the imported names match. **This is the proven path.**

pulls are IfNotPresent in deploy/helm/keda/values.yaml, so kubelet never tries
ghcr.io from the node itself.

If the admission-webhooks image cannot be obtained, `--set webhooks.enabled=false`
is a documented fallback (operator + metrics server still work; ScaledObjects are
then not schema-validated by KEDA).

.PARAMETER ChartVersion
KEDA chart / app version (default 2.21.2, the latest on 2026-12-18).
.PARAMETER Mirror
For the default (docker pull) path: optional ghcr mirror prefix used for pulling.
.PARAMETER ViaCrane
Use the crane-in-container path (recommended when Docker Desktop pulls stall).
.PARAMETER CraneMirror
Registry host used by -ViaCrane (default ghcr.nju.edu.cn).
.PARAMETER SkipInstall
Import only; do not run helm (used to finish an interrupted import).
.EXAMPLE
./scripts/tier3-install-keda.ps1 -ViaCrane
.EXAMPLE
./scripts/tier3-install-keda.ps1 -Mirror ghcr.nju.edu.cn
#>
param(
    [string]$ChartVersion = '2.21.2',
    [string]$Cluster = 'aiops',
    [string]$Mirror = '',
    [switch]$ViaCrane,
    [string]$CraneMirror = 'ghcr.nju.edu.cn',
    [switch]$SkipLoad,
    [switch]$SkipInstall
)

. (Join-Path $PSScriptRoot 'tier3-common.ps1')
$root = Get-RepoRoot
$logs = Join-Path $root 'logs\tier3'
New-Item -ItemType Directory -Force -Path $logs | Out-Null

$chart = Join-Path $logs "keda-$ChartVersion.tgz"
$chartUrl = "https://kedacore.github.io/charts/keda-$ChartVersion.tgz"
if (-not (Test-Path -LiteralPath $chart)) {
    Write-Host "==> downloading $chartUrl"
    Invoke-WebRequest -Uri $chartUrl -OutFile $chart -UseBasicParsing -TimeoutSec 120
}

$names = @('keda', 'keda-metrics-apiserver', 'keda-admission-webhooks')

if ($ViaCrane) {
    # --- crane-in-container path -----------------------------------------
    $crane = Join-Path $logs 'bin\crane'
    if (-not (Test-Path -LiteralPath $crane)) {
        Write-Host '==> installing crane into logs/tier3/bin (golang container, GOPROXY=goproxy.cn)'
        & docker run --rm -v "${logs}:/out" -e 'GOPROXY=https://goproxy.cn,direct' -e 'GOBIN=/out/bin' `
            golang:1.27-alpine go install github.com/google/go-containerregistry/cmd/crane@latest
        if ($LASTEXITCODE -ne 0 -or -not (Test-Path -LiteralPath $crane)) { throw 'crane install failed' }
    }

    $tars = @()
    foreach ($name in $names) {
        $tar = Join-Path $logs "keda-$name-nju.tar"
        $tars += $tar
        if (Test-Path -LiteralPath $tar) {
            Write-Host "==> reusing $tar"
            continue
        }
        Write-Host "==> crane pull $CraneMirror/kedacore/${name}:$ChartVersion -> $tar"
        & docker run --rm -v "${logs}:/out" golang:1.27-alpine `
            /out/bin/crane pull --platform linux/amd64 "$CraneMirror/kedacore/${name}:$ChartVersion" "/out/keda-$name-nju.tar"
        if ($LASTEXITCODE -ne 0) { throw "crane pull failed for $name" }
    }

    if (-not $SkipLoad) {
        foreach ($node in (Get-KindNodes -Cluster $Cluster)) {
            Write-Host "==> importing KEDA images into node $node"
            foreach ($name in $names) {
                $tar = Join-Path $logs "keda-$name-nju.tar"
                $remote = "/var/tmp/keda-$name.tar"
                & docker cp $tar "${node}:${remote}"
                if ($LASTEXITCODE -ne 0) { throw "docker cp to $node failed" }
                & docker exec $node ctr --namespace=k8s.io images import --digests --snapshotter=overlayfs $remote
                if ($LASTEXITCODE -ne 0) { throw "ctr images import failed on $node ($name)" }
                if ($CraneMirror -ne 'ghcr.io') {
                    # The chart (and values) reference ghcr.io/kedacore/<name>:<version>;
                    # retag the mirror name that came out of the tar.
                    & docker exec $node ctr --namespace=k8s.io images tag "$CraneMirror/kedacore/${name}:$ChartVersion" "ghcr.io/kedacore/${name}:$ChartVersion"
                    if ($LASTEXITCODE -ne 0) { throw "ctr images tag failed on $node ($name)" }
                }
                & docker exec $node rm -f $remote | Out-Null
            }
            $found = & docker exec $node ctr --namespace=k8s.io images ls -q | Select-String -Pattern 'ghcr.io/kedacore/'
            Write-Host "--- $node ---"
            $found | ForEach-Object { $_.Line }
        }
    }
} else {
    # --- docker pull + save + ctr import path ------------------------------
    $targets = @()
    foreach ($name in $names) {
        $target = "ghcr.io/kedacore/${name}:$ChartVersion"
        $targets += $target
        if ($Mirror) {
            $src = "$Mirror/kedacore/${name}:$ChartVersion"
            Write-Host "==> docker pull $src (mirror)"
            & docker pull $src
            if ($LASTEXITCODE -ne 0) { throw "pull failed: $src" }
            & docker tag $src $target
        } else {
            Write-Host "==> docker pull $target (if this stalls, use -ViaCrane)"
            & docker pull $target
            if ($LASTEXITCODE -ne 0) { throw "pull failed: $target (retry with -ViaCrane or -Mirror)" }
        }
    }
    if (-not $SkipLoad) {
        $tar = Join-Path $logs 'keda-images.tar'
        Write-Host "==> docker save -> $tar"
        & docker save @targets -o $tar
        if ($LASTEXITCODE -ne 0) { throw 'docker save failed' }
        Import-TarIntoKindNodes -TarPath $tar -Cluster $Cluster
    }
}

if ($SkipInstall) {
    Write-Host 'SkipInstall set: images imported, helm not run.'
    return
}

Write-Host '==> helm upgrade --install keda'
& helm upgrade --install keda $chart --namespace keda --create-namespace `
    -f (Join-Path $root 'deploy/helm/keda/values.yaml') --wait --timeout 5m
if ($LASTEXITCODE -ne 0) {
    throw 'KEDA install failed. If the admission-webhooks image is the problem, retry with --set webhooks.enabled=false (see deploy/helm/keda/values.yaml).'
}

Write-Host '==> verifying'
& kubectl get crd scaledobjects.keda.sh
& kubectl -n keda get pods -o wide
& kubectl -n keda get deploy
Write-Host 'Done. Next (after lead go-ahead): scripts/tier3-deploy.ps1'
