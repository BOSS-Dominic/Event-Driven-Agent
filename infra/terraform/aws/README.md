# EDAP AWS reference stack (Terraform)

Cloud-ready reference infrastructure for the EDAP event-driven agent:
**EKS + MSK + RDS PostgreSQL + ElastiCache Redis + ECR + S3 + Secrets Manager +
IAM/IRSA**, in a 3-AZ VPC with private subnets and NAT. Managed Kafka/Redis/
Postgres replace the local Compose services; application code is unchanged.

> **Status: statically validated only.** `terraform fmt -check -recursive` and
> `terraform validate` pass (Terraform 1.17.3, aws 6.75.0, random 3.9.1,
> tls 4.4.2). `.terraform.lock.hcl` tracks `linux_amd64` + `windows_amd64`
> hashes and was verified with a clean registry
> `init -backend=false -lockfile=readonly` (lock unmodified) plus `validate`.
> **`terraform plan` / `apply` were not run** — there are no AWS credentials in
> this environment and no cloud resources were created. See
> [`docs/cloud.md`](../../../docs/cloud.md) for the full validation table,
> gaps and runbook. Use plain registry `terraform init`; the local
> `I:/tools/cloud/mirror` was a download-speed workaround and its unpacked
> packages do not hash-match the lock.

## What it creates

| Area | Resources |
| --- | --- |
| Network | VPC `10.42.0.0/16`, 3 AZs, 3 public `/24` + 3 private `/20` subnets, IGW, 3 NAT gateways (`single_nat_gateway = true` for dev), route tables, S3 gateway endpoint, VPC flow logs |
| EKS | Cluster (control-plane logs, KMS secrets encryption, private subnets, service CIDR `10.100.0.0/16`, API access config), managed node group (AL2023, ON_DEMAND, `m6i.large` x3), VPC-CNI (network policy agent enabled), CoreDNS, kube-proxy, EBS CSI addon with IRSA; OIDC provider; IRSA roles (`eso`, `ebs_csi`, `loki`, `tempo`, `backup`) |
| Kafka | Amazon MSK provisioned, 3 brokers across the 3 AZs, Kafka 3.9.0, `kafka.m5.large`, 100 GiB/broker, `TLS_PLAINTEXT` client listener + encrypted in-cluster, CloudWatch broker logs, SG restricted to EKS nodes; optional Prometheus open monitoring |
| PostgreSQL | RDS PostgreSQL 16, Multi-AZ, `db.r6g.large`, 50 GiB gp3 (autoscaling to 200), encrypted, private, `rds.force_ssl = 1`, 7-day backups, final snapshot + deletion protection, CloudWatch `postgresql`/`upgrade` logs |
| Redis | ElastiCache Redis 7.1, 2 nodes (`cache.t4g.medium`) with Multi-AZ + automatic failover, at-rest encryption, snapshots 5 days, private; **no AUTH/TLS** (app limitation) |
| Images | ECR repositories `edap/{gateway,aggregator,lag-exporter,tool-service,executor,fault-http,python,vllm}`, immutable tags, scan on push, lifecycle (untagged 14d / keep 30 tagged) |
| Storage | S3 `edap-<env>-<account>-{loki,tempo,backups}`: Block Public Access, BucketOwnerEnforced, versioning, SSE-S3, TLS-only policy, lifecycle (loki 30d, tempo 90d, backups Glacier IR after 30d / expire 365d) |
| Secrets | `random_password` for RDS, `TOOL_API_KEY`, `GRAFANA_ADMIN_PASSWORD`, `executorApiToken` (executor approval API/UI bearer token); Secrets Manager `edap/<env>/app` JSON (DSN built from the RDS endpoint, optional `LLM_*`, `executorNotifyWebhookUrl` and other `extra_app_secret_values`) |
| IAM | EKS cluster/node roles, KMS key for EKS secrets, OIDC provider, 5 IRSA roles with least-privilege inline policies scoped to the app secret / S3 buckets |

## Usage

```bash
cd infra/terraform/aws
cp terraform.tfvars.example terraform.tfvars   # edit: region, admin CIDRs, sizes
terraform init
terraform fmt -check -recursive
terraform validate
terraform plan -out tfplan
terraform apply tfplan
```

Add an encrypted remote backend (S3 + DynamoDB lock) and a separate state
key/workspace per environment before a real deployment. **State contains the
generated secrets** (RDS password, tool API key, Grafana admin password).

After `terraform apply`, the non-secret endpoints and IRSA role ARNs are written
into the GitOps files by:

```powershell
./scripts/cloud/render-gitops-aws.ps1 -Environment prod -DryRun   # preview
./scripts/cloud/render-gitops-aws.ps1 -Environment prod           # write
```

The script replaces `REPLACE_AFTER_APPLY_*` placeholders in
`deploy/helm/edap/values-prod.yaml`, `deploy/gitops/overlays/prod/kafka-init-job.yaml`
and `deploy/gitops/values/external-secrets/prod.yaml` (or the `staging`
equivalents) from `terraform output -json`. The DSN password never enters Git:
the prod/staging overlay patches the executor's `POSTGRES_DSN` env to a
`secretKeyRef` on `edap-secrets`, which External Secrets Operator syncs from
Secrets Manager.

## Inputs and outputs

`variables.tf` documents every input; `terraform.tfvars.example` is a prod
starting point (a commented dev/staging section enables single NAT, non-Multi-AZ
RDS, no deletion protection). Important inputs:

* `aws_region`, `project_name` (`edap`), `environment` (`dev|staging|prod` —
  also the Secrets Manager prefix `edap/<env>/app`)
* `eks_public_access_cidrs` — **replace `0.0.0.0/0` with your admin CIDR(s)**;
  set `eks_endpoint_public_access = false` for a private-only API
* `cluster_version` (`1.34`), node group sizing, `eks_deletion_protection`
* `msk_kafka_version` (`3.9.0`), `msk_instance_type`, `enable_msk_open_monitoring`
* `rds_*`, `redis_*`, `ecr_repositories`, `llm_base_url`, `llm_model`,
  `llm_api_key` (sensitive, prefer `TF_VAR_llm_api_key`), `extra_app_secret_values` (sensitive)

Outputs: cluster name/endpoint/CA/kubeconfig command, VPC/subnets/service CIDR,
MSK plaintext + TLS bootstrap brokers, RDS endpoint/address/port/database,
`redis_addr` (`host:6379`), ECR URLs, S3 bucket names, app secret name/ARN/keys
(never values), IRSA role ARNs and `gitops_aws_values` (consumed by the render
script).

## Known constraints / gaps

These are documented in detail in [`docs/cloud.md`](../../../docs/cloud.md)
("Gaps"); the important ones:

* **Kafka plaintext / no MSK Serverless**: Go `kafka-go` clients have no
  TLS/SASL config, so the app uses MSK plaintext 9092 inside the VPC (SG-open
  only to EKS nodes). TLS 9094 and IAM 9098 SG rules are ready for a future
  client change. MSK Serverless is not compatible until then.
* **Redis no AUTH/TLS**: the aggregator builds go-redis with `Addr` only;
  `transit_encryption_enabled = false` and no `auth_token`. At-rest encryption
  and Multi-AZ are on.
* **RDS TLS**: `sslmode=require` (encrypted, no cert verification); IAM DB auth
  is off (executor reads a password DSN).
* **No plan/apply**: versions (EKS `1.34`, MSK `3.9.0`, ElastiCache `7.1`,
  RDS `16` default minor) and runtime behaviour are unverified against AWS;
  check regional availability before applying. MSK/RDS creation takes tens of
  minutes.
* **Lock file**: `.terraform.lock.hcl` is committed with `linux_amd64` +
  `windows_amd64` hashes and was verified by a clean registry
  `init -backend=false -lockfile=readonly`. Add `darwin_arm64` with
  `terraform providers lock -platform=darwin_arm64` if needed. Do **not** use
  the local `I:/tools/cloud/mirror` for hash verification — its unpacked
  packages do not match the registry-lock hashes; plain registry `terraform init`
  is the supported path.
* **Executor real-mode secret**: the app secret now also contains
  `executorApiToken` (random 40-char bearer token; referenced as
  `EXECUTOR_API_TOKEN` by the executor in prod/staging, non-optional) and
  optionally `executorNotifyWebhookUrl` (add via `extra_app_secret_values`).
  The overlay passes those through `edap-secrets`; see `docs/cloud.md` §5.
  Rotating the token = rotate the secret, let ESO refresh, restart executor
  pods.
* **Addon versions** use `most_recent = true`; pin `addon_version` once
  validated in your region.
* **No GPU node group / vLLM deployment**; **no cluster autoscaler**; **no
  backup CronJob** (bucket + IRSA role reserved); **no ALB/ingress controller**
  (no IRSA role for it).
* **Destroy**: RDS/EKS deletion protection default true; S3 buckets have no
  `force_destroy`; ECR `force_delete` false. Disable/empty deliberately.
