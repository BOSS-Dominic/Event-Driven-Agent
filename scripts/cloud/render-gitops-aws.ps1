#requires -Version 5.1
<#
.SYNOPSIS
Fill the REPLACE_AFTER_APPLY_* placeholders in the GitOps values from
`terraform output -json` of the AWS stack.

.DESCRIPTION
After `terraform apply` in infra/terraform/aws (for -Environment prod or
staging), the non-secret endpoints and IRSA role ARNs are known: MSK bootstrap
brokers, RDS address, ElastiCache endpoint, VPC/service CIDRs, AWS region and
the ESO IRSA role ARN. This script substitutes them into the three files the
GitOps apps read for that environment:

  prod:
    deploy/helm/edap/values-prod.yaml
    deploy/gitops/overlays/prod/kafka-init-job.yaml
    deploy/gitops/values/external-secrets/prod.yaml
  staging:
    deploy/gitops/overlays/staging/values.yaml
    deploy/gitops/overlays/staging/kafka-init-job.yaml
    deploy/gitops/values/external-secrets/staging.yaml

It never touches secret values: the RDS password, tool API key and Grafana
admin password are written by Terraform to Secrets Manager and synced by
External Secrets Operator. The `postgresDsn` placeholder in the values files is
replaced with the RDS *host* only; the production/staging Kustomize overlay
replaces the whole env var with a secretKeyRef to `edap-secrets/POSTGRES_DSN`.

Review the diff, then commit through a PR. Run with -DryRun to preview.

.PARAMETER Environment
prod or staging (must match the Terraform workspace/state environment).

.PARAMETER TerraformDir
Terraform module directory. Defaults to infra/terraform/aws relative to the
repository root. Ignored when -OutputsFile is given.

.PARAMETER OutputsFile
Optional path to a JSON file captured earlier with `terraform output -json`
(for example from CI where Terraform state is remote). When omitted the script
runs `terraform -chdir=<TerraformDir> output -json`.

.PARAMETER RepoRoot
Repository root. Defaults to two levels above this script; override for tests.

.PARAMETER DryRun
Print the replacements without writing the files.

.EXAMPLE
./scripts/cloud/render-gitops-aws.ps1 -Environment prod -DryRun
./scripts/cloud/render-gitops-aws.ps1 -Environment prod
#>
param(
    [ValidateSet('prod', 'staging')]
    [string]$Environment = 'prod',
    [string]$TerraformDir = 'infra/terraform/aws',
    [string]$OutputsFile = '',
    [string]$RepoRoot = '',
    [switch]$DryRun
)

$ErrorActionPreference = 'Stop'

if (-not $RepoRoot) { $RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path }
$RepoRoot = (Resolve-Path $RepoRoot).Path

function Get-TfOutputs {
    if ($OutputsFile) {
        if (-not (Test-Path -LiteralPath $OutputsFile)) { throw "outputs file not found: $OutputsFile" }
        return (Get-Content -Raw -LiteralPath $OutputsFile | ConvertFrom-Json)
    }
    $tf = Get-Command terraform -ErrorAction SilentlyContinue
    if (-not $tf) { throw 'terraform not found on PATH; install it or pass -OutputsFile <terraform output -json>' }
    $tfDir = if ([System.IO.Path]::IsPathRooted($TerraformDir)) { $TerraformDir } else { Join-Path $RepoRoot $TerraformDir }
    $raw = & $tf.Source "-chdir=$tfDir" output -json 2>&1
    if ($LASTEXITCODE -ne 0) { throw "terraform output failed: $($raw -join "`n")" }
    return (($raw -join "`n") | ConvertFrom-Json)
}

function Get-OutputValue($outputs, [string]$name) {
    $prop = $outputs.PSObject.Properties[$name]
    if ($null -eq $prop) { throw "terraform output '$name' not found; is the stack applied for environment '$Environment'?" }
    return $prop.Value.value
}

$outputs = Get-TfOutputs
$gitops = Get-OutputValue $outputs 'gitops_aws_values'
if ($gitops.environment -and $gitops.environment -ne $Environment) {
    throw "terraform outputs are for environment '$($gitops.environment)' but -Environment is '$Environment'"
}

$rdsAddress = Get-OutputValue $outputs 'rds_address'
$replacements = [ordered]@{
    # Redis token includes the port so the values' `:6379` suffix stays intact.
    'REPLACE_AFTER_APPLY_REDIS_ENDPOINT:6379' = [string]$gitops.redis_addr
    'REPLACE_AFTER_APPLY_MSK_BOOTSTRAP'       = [string]$gitops.kafka_bootstrap
    'REPLACE_AFTER_APPLY_RDS_ENDPOINT'        = [string]$rdsAddress
    'REPLACE_AFTER_APPLY_VPC_CIDR'            = [string]$gitops.vpc_cidr
    'REPLACE_AFTER_APPLY_SERVICE_CIDR'        = [string]$gitops.service_cidr
    'REPLACE_AFTER_APPLY_AWS_REGION'          = [string]$gitops.aws_region
    'REPLACE_AFTER_APPLY_ESO_ROLE_ARN'        = [string]$gitops.eso_role_arn
}

foreach ($k in $replacements.Keys) {
    if ([string]::IsNullOrWhiteSpace($replacements[$k])) { throw "output for $k is empty; refusing to write an empty value" }
}

$files = if ($Environment -eq 'prod') {
    @(
        'deploy/helm/edap/values-prod.yaml',
        'deploy/gitops/overlays/prod/kafka-init-job.yaml',
        'deploy/gitops/values/external-secrets/prod.yaml'
    )
} else {
    @(
        'deploy/gitops/overlays/staging/values.yaml',
        'deploy/gitops/overlays/staging/kafka-init-job.yaml',
        'deploy/gitops/values/external-secrets/staging.yaml'
    )
}

$leftoverPattern = 'REPLACE_AFTER_APPLY_[A-Z0-9_]+'
$hadLeftovers = $false

foreach ($rel in $files) {
    $path = Join-Path $RepoRoot $rel
    if (-not (Test-Path -LiteralPath $path)) { throw "file not found: $path" }
    $text = [System.IO.File]::ReadAllText($path)
    $count = 0
    foreach ($token in $replacements.Keys) {
        if ($text.Contains($token)) {
            $text = $text.Replace($token, $replacements[$token])
            $count++
        }
    }
    $remaining = [regex]::Matches($text, $leftoverPattern) | ForEach-Object { $_.Value } | Sort-Object -Unique
    if ($remaining) {
        $hadLeftovers = $true
        Write-Host ("  {0}: replaced {1} token(s); STILL HAS: {2}" -f $rel, $count, ($remaining -join ', ')) -ForegroundColor Yellow
    } else {
        Write-Host ("  {0}: replaced {1} token(s); no placeholders left" -f $rel, $count)
    }
    if ($count -gt 0 -and -not $DryRun) {
        [System.IO.File]::WriteAllText($path, $text, (New-Object System.Text.UTF8Encoding($false)))
    }
}

if ($DryRun) {
    Write-Host "DryRun: no files written. Values used for $Environment (non-secret):"
    foreach ($k in $replacements.Keys) { Write-Host ("  {0} = {1}" -f $k, $replacements[$k]) }
    if ($hadLeftovers) { throw 'Unresolved REPLACE_AFTER_APPLY_* tokens remain (see above).' }
    Write-Host 'DryRun complete; re-run without -DryRun to write the files.'
} elseif ($hadLeftovers) {
    throw 'Some REPLACE_AFTER_APPLY_* tokens were not resolved (see above); fix the values or outputs before committing.'
} else {
    Write-Host "Done. Review 'git diff', commit through a PR, and let Argo CD sync $Environment."
}
