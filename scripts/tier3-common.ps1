# Shared helpers for the Tier 3 scripts (dot-source from the other tier3-*.ps1).
# Not a standalone script.
Set-StrictMode -Version Latest
# NOTE: keep this 'Continue'. The scripts run on Windows PowerShell 5.1, where
# a native command that writes progress to stderr (docker build/pull, kubectl
# warnings) becomes a terminating NativeCommandError if EAP is 'Stop' -- even
# when the command succeeds. Every script checks $LASTEXITCODE and uses
# explicit throw, so failures are still loud.
$ErrorActionPreference = 'Continue'

$script:RepoRoot = Split-Path -Parent $PSScriptRoot
$script:LogsDir = Join-Path $script:RepoRoot 'logs\tier3'
$script:DefaultCluster = 'aiops'

function Get-RepoRoot { return $script:RepoRoot }

function Get-KindExe {
    $cmd = Get-Command kind -ErrorAction SilentlyContinue
    if ($cmd) { return $cmd.Source }
    # kind was installed with winget and its package dir is not always on the
    # PATH of a fresh shell; the docs reference this exact path.
    $candidates = @(
        'C:\Users\19223\AppData\Local\Microsoft\WinGet\Packages\Kubernetes.kind_Microsoft.Winget.Source_8wekyb3d8bbwe\kind.exe',
        (Join-Path $env:LOCALAPPDATA 'Microsoft\WinGet\Packages\Kubernetes.kind_Microsoft.Winget.Source_8wekyb3d8bbwe\kind.exe')
    )
    foreach ($c in $candidates) { if (Test-Path $c) { return $c } }
    throw 'kind.exe not found. Add it to PATH or edit Get-KindExe in scripts/tier3-common.ps1.'
}

function Get-KindNodes([string]$Cluster = $script:DefaultCluster) {
    $nodes = & (Get-KindExe) get nodes --name $Cluster
    if ($LASTEXITCODE -ne 0 -or -not $nodes) { throw "kind cluster '$Cluster' has no nodes." }
    return @($nodes)
}

<#
Import registry images into every kind node's containerd store.
`docker save` + `ctr images import` is used instead of `kind load docker-image`
because the latter failed with "content digest not found" on this Docker Desktop
store (see docs/kind-acceptance.md). The tar is copied into the node with
`docker cp` instead of stdin redirection so the non-ASCII repo path does not go
through cmd.exe.

IMPORTANT: copy to `/var/tmp`, not `/tmp`: the kind node mounts a tmpfs over
`/tmp`, so `docker cp ...:/tmp/x` succeeds (exit 0) but the file is hidden by
the tmpfs and `ctr import` reports "no such file or directory". `/var/tmp` is on
the node's writable overlay and visible to `docker exec`.

Docker 29's `docker save` emits an OCI-layout archive (`blobs/sha256/...`)
rather than the legacy docker-save layout; `ctr images import` accepts it.
#>
function Import-TarIntoKindNodes {
    param(
        [Parameter(Mandatory = $true)][string]$TarPath,
        [string]$Cluster = $script:DefaultCluster,
        [string]$RemoteName = '/var/tmp/edap-images.tar'
    )
    if (-not (Test-Path -LiteralPath $TarPath)) { throw "tar not found: $TarPath" }
    foreach ($node in (Get-KindNodes -Cluster $Cluster)) {
        Write-Host "==> importing $(Split-Path -Leaf $TarPath) into node $node"
        & docker cp $TarPath "${node}:${RemoteName}"
        if ($LASTEXITCODE -ne 0) { throw "docker cp to $node failed" }
        & docker exec $node ctr --namespace=k8s.io images import --digests --snapshotter=overlayfs $RemoteName
        if ($LASTEXITCODE -ne 0) { throw "ctr images import failed on $node" }
        & docker exec $node rm -f $RemoteName | Out-Null
    }
}
