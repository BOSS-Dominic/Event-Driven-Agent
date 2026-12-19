# Cloud-ready AWS package: IaC, GitOps, release pipeline and production baseline

Status: **cloud-ready package delivered and statically validated; nothing was
applied to AWS, Argo CD was not installed, and the release workflow was not run
on GitHub.** This page states exactly what was verified, how, and what remains
unverified or missing. Written 2026-12-19 as part of task-11.

Work paused by the lead at wrap-up; the items marked **not run** below are
deliberately not claimed. No commits or pushes were made; everything is in the
working tree for root review.

## 1. Verification summary

| Area | What was checked | Result | Label |
| --- | --- | --- | --- |
| Terraform format | `terraform fmt -check -recursive` (v1.17.3) | exit 0 | **verified-static** |
| Terraform config | `terraform validate` with providers aws 6.75.0, random 3.9.1, tls 4.4.2 | `Success! The configuration is valid.` | **verified-static** |
| Terraform plan/apply | `aws` provider credentials, EKS/MSK/RDS/Redis creation | **not run** — no AWS credentials, no resources created | **not-run** |
| Helm chart lint | `helm lint` (v4.3.2) with default values and `values-prod.yaml` | `0 chart(s) failed` (both) | **verified-static** |
| Helm render | `helm template` default (45,655 bytes) and with `values-prod.yaml` (57,231 bytes) | exit 0 | **verified-static** |
| Rendered manifests | `kubeconform` v0.8.0 `-strict -kubernetes-version 1.34.0` on prod render: 42 resources incl. PDB, NetworkPolicy, ExternalSecret, ScaledObject, ServiceMonitor | 42 valid / 0 invalid / 0 errors | **verified-static** |
| GitOps overlays | `kustomize build --enable-helm --load-restrictor LoadRestrictionsNone` (kustomize v5.8.3 + helm v4.3.2) | prod 44 docs, staging 40 docs, dev 27 docs; all exit 0 | **verified-static** |
| Overlay output | `kubeconform -strict` on prod overlay (44) and staging overlay (40) | 44/44 and 40/40 valid | **verified-static** |
| Overlay patches | Inspected rendered Deployments: pod securityContext, container securityContext, `/tmp` emptyDir for Python, executor DSN secretKeyRef | applied as intended (details in §7) | **verified-static** |
| Argo CD manifests | `kubeconform -strict` on 26 resources: AppProject, 3 root apps, 13 child apps, 2 Grafana ExternalSecrets, 4 `alerts/*.yaml` PrometheusRules | 26/26 valid | **verified-static** |
| Argo CD install + sync | Install Argo CD in kind, apply project/root app, observe sync waves | **not run** — paused for wrap-up; no kind changes made | **not-run** |
| Third-party chart values | Render ESO 2.15.0 / KEDA 2.21.2 / kube-prometheus-stack 96.8.2 with our values | **not run** — charts were downloaded for inspection but `helm template` was not run against them; chart/version keys were checked by reading their `values.yaml` | **not-run** |
| Release workflow | `actionlint` v1.7.12 on `release.yml` + `ci.yml` | exit 0, no findings | **verified-static** |
| Release workflow execution | Build/push/SBOM/Trivy/cosign/PR/smoke on GitHub runners | **not run** — no commit/push allowed, workflow never triggered; SBOM/scan/sign/smoke steps therefore unverified in CI | **not-run** |
| Image-tag updater | `scripts/cloud/update_image_tags.py` on copies of prod/staging values | 7/7 tags rewritten, rerun idempotent, unknown/missing component exits 1 | **verified-local** (script logic only) |
| GitOps placeholder renderer | `scripts/cloud/render-gitops-aws.ps1` with a **synthetic** `terraform output -json` fixture, `-DryRun` and a temp repo copy | 5+1+2 tokens replaced, no real placeholders left; actual `terraform output` unavailable without apply | **verified-local** (synthetic outputs) |
| YAML syntax | `yaml.safe_load_all` over 43 new YAML files | 40 plain YAML parse; the 3 Helm templates are intentionally not plain YAML (validated by `helm lint/template` and kubeconform) | **verified-static** |
| Cloud resources | AWS account touched | **none** | **not-run** |

Environment: Terraform, kubeconform, actionlint, kustomize, the AWS provider
zip, chart tarballs and caches were placed on `I:` (`I:\tools\cloud\...`), not
on `C:`. No secrets from `.env` were read or printed.

## 2. What was delivered

```
infra/terraform/aws/            AWS reference stack (17 files)
  versions.tf providers.tf variables.tf data.tf locals.tf
  vpc.tf ecr.tf eks.tf iam.tf msk.tf rds.tf elasticache.tf
  s3.tf secrets.tf outputs.tf .gitignore terraform.tfvars.example
  README.md
infra/images/vllm.Dockerfile    thin re-tag of upstream vllm/vllm-openai:v0.31.0
deploy/helm/edap/
  templates/pdb.yaml            NEW opt-in PodDisruptionBudgets
  templates/networkpolicy.yaml  NEW opt-in default-deny ingress + egress baseline
  templates/externalsecret.yaml NEW opt-in Secrets Manager -> edap-secrets
  values-prod.yaml              production values (NEW)
deploy/gitops/
  README.md
  argocd/projects/edap-project.yaml
  argocd/root-apps/{dev,staging,prod}.yaml
  argocd/apps/{dev,staging,prod}/*.yaml   (edap, alerts, keda, monitoring [+ external-secrets, monitoring-secrets])
  argocd/install/argocd-values.yaml       argocd-cm kustomize.buildOptions + Argo CD HA values
  overlays/{dev,staging,prod}/            kustomize + helm inflation, security patches, DSN secret patch
    (prod|staging): storageclass-gp3.yaml, kafka-init-job.yaml
    dev: values.yaml
  values/external-secrets/{staging,prod}.yaml
  values/keda/values.yaml
  values/monitoring/kube-prometheus-stack-{dev,staging,prod}.yaml
  cluster/monitoring-secrets/{staging,prod}/externalsecret-grafana.yaml
.github/workflows/release.yml   GHCR build/push, SBOM, Trivy, cosign, GitOps PR, smoke, release
scripts/cloud/update_image_tags.py
scripts/cloud/render-gitops-aws.ps1
docs/cloud.md                   this file
```

Not modified: existing chart templates (`values.yaml`, `executor-rbac.yaml`,
`_helpers.tpl`, workloads, ScaledObject, ServiceMonitors, RBAC, migrations),
`cmd/`, `internal/`, `python/`, `deploy/compose.yml`, existing alerts,
`README.md`, `docs/roadmap.md`. `alerts/` is consumed read-only by the GitOps
`alerts` app (including `alerts/slo-rules.yaml`, added by another teammate).

## 3. AWS architecture (reference path)

```
Route 53 / operator CIDR ──► EKS public API endpoint (restricted CIDR)
                                   │
 VPC 10.42.0.0/16, 3 AZs           ▼
 ┌────────────────────────────────────────────────────────────────────┐
 │ public /24 x3  ── NAT GW x3 (or 1) ── IGW                         │
 │ private /20 x3 ── EKS managed node group (AL2023, ON_DEMAND)       │
 │                    EKS control plane (private subs, all logs,      │
 │                    KMS secrets encryption, service CIDR 10.100/16) │
 │                    MSK 3 brokers (3.9.0, kafka.m5.large, 100 GiB)  │
 │                    RDS PostgreSQL 16 Multi-AZ (db.r6g.large, 50 GiB│
 │                    gp3, rds.force_ssl=1, 7-day backups, PI off)    │
 │                    ElastiCache Redis 7.1 (2 x cache.t4g.medium,    │
 │                    Multi-AZ, at-rest encryption, no AUTH/TLS*)     │
 │                    S3 gateway endpoint                             │
 │                    VPC flow logs -> CloudWatch Logs                │
 └────────────────────────────────────────────────────────────────────┘
 ECR: edap/{gateway,aggregator,lag-exporter,tool-service,executor,
           fault-http,python,vllm}   (immutable tags, scan on push, lifecycle)
 S3: <name>-<account>-{loki,tempo,backups} (BPA, SSE-S3, versioning, TLS-only)
 Secrets Manager: edap/<env>/app (POSTGRES_DSN, TOOL_API_KEY,
                  GRAFANA_ADMIN_PASSWORD, optional LLM_* / extra keys)
 IAM: EKS cluster role, node role, KMS key; IRSA roles for ESO, EBS CSI,
      Loki (monitoring/loki), Tempo (monitoring/tempo), backup (reserved)
```

\* **Managed Kafka/Redis/Postgres replace Compose.** The application code is
unchanged and currently constrains the security options; see §9 "Gaps":
Kafka is reached on MSK plaintext 9092 (TLS listener 9094 enabled and SG-open,
but `kafka-go` has no TLS/SASL config), Redis has no AUTH/TLS (go-redis uses
`Options{Addr}` only), Postgres uses `sslmode=require` (encryption, no server
cert verification). The data stores are private, reachable only from the EKS
node security group, and RDS/Redis are not publicly accessible.

## 4. GitOps sync path

One Argo CD instance per environment/cluster. Apply the `AppProject`, then the
root Application; the root app creates the child Applications, which sync in
waves:

| Wave | Application | Source | Destination |
| --- | --- | --- | --- |
| −30 | `external-secrets-<env>` | Helm `external-secrets` 2.15.0 + values (`ClusterSecretStore` via `extraObjects`) | `external-secrets` |
| −25 | `keda-<env>` | Helm `keda` 2.21.2 + shared values | `keda` |
| −20 | `edap-<env>` | Kustomize overlay → Helm chart inflated with `values-prod.yaml` / staging `values.yaml` | `edap` |
| −15 | `monitoring-secrets-<env>` | `cluster/monitoring-secrets/<env>/` (Grafana admin ExternalSecret) | `monitoring` |
| −10 | `monitoring-<env>` | Helm `kube-prometheus-stack` 96.8.2 + env values | `monitoring` |
| −5 | `alerts-<env>` | `alerts/` directory (PrometheusRules) | `monitoring` |

* **Dev** (`deploy/gitops/overlays/dev`) has no ESO/KEDA-secret dependency:
  apps are `edap`, `monitoring`, `alerts`, `keda`; it mirrors the verified kind
  stack (`host.docker.internal` endpoints, local `edap-*:tier3` images,
  `ragAutoIngest: false`, PDB/NetworkPolicy/ExternalSecret off).
* **Staging** = production shape with smaller replicas and
  `edap/staging/app`; **prod** = `values-prod.yaml` + `edap/prod/app`.
* Within the edap app, the ExternalSecret is annotated sync-wave `-1`, the gp3
  StorageClass `-20`, and the Kafka topic-init Job is an Argo CD `Sync` hook at
  wave `-5`.
* `argocd-cm` **must** set
  `kustomize.buildOptions: "--enable-helm --load-restrictor LoadRestrictionsNone"`
  (see `deploy/gitops/argocd/install/argocd-values.yaml`), because the edap app
  inflates the chart with Kustomize and reads the chart/values from
  `deploy/helm`. Supply-chain note: `--enable-helm` lets repo content run
  Helm/repo-server code; keep write access to `main` restricted (branch
  protection + reviewed PRs + pinned actions).

Secrets flow:

```
Terraform random_password ─► Secrets Manager edap/<env>/app (JSON)
        │                                   │
        │                                   ├─ IRSA: ESO role (sub external-secrets/external-secrets)
        │                                   ▼
        │                        ExternalSecret edap/edap-app  ──► Secret edap-secrets
        │                          (in edap overlay, wave -1)       POSTGRES_DSN, TOOL_API_KEY, LLM_*
        │                                                         │
        │                                   executor env POSTGRES_DSN ──► secretKeyRef (overlay patch)
        │                                   tool-service/Python TOOL_API_KEY, LLM_* ──► existing chart refs
        └─ ExternalSecret monitoring/grafana-admin ──► Secret grafana-admin (admin-user/admin-password)
```

No credential is written to Git. `values-prod.yaml` contains only a clearly
marked placeholder DSN that the prod overlay replaces with the secretKeyRef
(fail-closed: the reference is **not** optional).

## 5. Production values, security baseline and NetworkPolicy

`deploy/helm/edap/values-prod.yaml` (also see §6 for how it is rendered):

* External endpoints: MSK bootstrap, ElastiCache `host:6379`, in-cluster
  Prometheus URL; Postgres DSN via secret; `images.pullPolicy: Always`;
  GHCR repositories; `REPLACE_AFTER_FIRST_RELEASE` tags until the release
  workflow promotes SHA tags.
* Replicas: gateway 3, aggregator 2 (KEDA 2–6), lag-exporter 2, tool-service 2,
  executor 2, mcp 2, agent-consumer 2, agent-api 2; fault-http disabled.
* KEDA: `minReplicaCount: 2`, `maxReplicaCount: 6`, lag threshold 100,
  activation 50, polling 15s, cooldown 300s, `kafkaVersion: 1.0.0`
  (Kafka-3.9-compatible default verified in kind). The kafka-init hook creates
  `raw_events` with 6 partitions, `incidents`/`actions` 3, `dead_letter` 1
  (RF 3) so all 6 replicas can hold partitions.
* Resources: Go 100m/128Mi → 500m/512Mi; Python 100m/384Mi → 1 CPU/1Gi
  (per-component limits are not supported by the chart; see Gaps).
* PDBs: 8 (`gateway`, `aggregator`, `lag-exporter`, `tool-service`, `executor`,
  `mcp`, `agent-consumer`, `agent-api`), `minAvailable: 1`,
  `unhealthyPodEvictionPolicy: AlwaysAllow`. Only components with replicas ≥ 2
  are listed, so a 1-replica Deployment never blocks a node drain.
* NetworkPolicy (chart template, enabled in prod/staging):
  * `default-deny-ingress` for every pod in `edap`;
  * per-component allows: gateway HTTP from `monitoring` (Alertmanager) and
    `ingress-nginx` peers; metrics from `monitoring` to gateway, aggregator,
    lag-exporter, tool-service, executor; tool-service gRPC, MCP and fault-http
    from pods in the same namespace; executor and agent-api HTTP from
    `ingress-nginx` (or `extraPeers`); **agent-consumer accepts no ingress**;
  * optional `default-deny-egress` (enabled in prod/staging) allowing DNS, the
    VPC CIDR (MSK/RDS/Redis/Prometheus/Tempo), the EKS service CIDR
    (kube-apiserver + in-cluster Services), HTTPS/443 to external LLM APIs, plus
    `egress.extraRules`. Kafka/RDS/Redis reachability is also enforced by AWS
    security groups.
  * NetworkPolicies need the VPC CNI network-policy agent: Terraform sets
    `enableNetworkPolicy: "true"` on the `vpc-cni` addon.
  * Rollback if egress rules misbehave: `networkPolicy.egress.enabled: false`
    (ingress-only), or `networkPolicy.enabled: false` (no policies).
* SecurityContext baseline (applied by the **prod/staging overlay patches**,
  since existing chart templates cannot be edited):
  * pod: `runAsNonRoot: true`, `seccompProfile: RuntimeDefault`;
  * container: `allowPrivilegeEscalation: false`,
    `readOnlyRootFilesystem: true`, `capabilities.drop: [ALL]`,
    `seccompProfile: RuntimeDefault`;
  * Python Deployments additionally get an `emptyDir` at `/tmp` (HOME/chromadb/
    onnx scratch; the existing RAG cache stays at `/tmp/rag`).
  * Go images already run as UID 65534 and Python as 10001, so `runAsNonRoot`
    relies on the image USER. **Not live-tested**; if a Python dependency needs
    another writable path or a Go service writes outside `/tmp`, relax
    `readOnlyRootFilesystem` for that Deployment in the overlay.
* Secrets/IRSA: ESO controller SA annotated with the Terraform ESO role ARN
  (`external-secrets/external-secrets`); `ClusterSecretStore` uses ESO
  `auth.jwt.serviceAccountRef`; EBS CSI role is attached by the addon
  (`service_account_role_arn`); Loki/Tempo/backup roles are provisioned for the
  optional workloads and reserved for a future backup CronJob (not deployed).
* Image pull: chart does not support `imagePullSecrets`; GHCR packages must be
  public (or add a pull-secret patch). Documented in Gaps.

## 6. Runbook (not executed — no AWS credentials / paused)

Prerequisites: AWS account + credentials with permissions for the resources
above; Terraform ≥ 1.9; `kubectl`, `helm`, `kustomize` (with `--enable-helm`),
Argo CD CLI (optional). Use an encrypted remote backend (S3 + DynamoDB lock)
and a separate state key/workspace per environment; **state contains the
generated RDS/tool/Grafana secrets**.

```bash
# 1. Terraform (from a clean checkout; uses I:/tools/cloud on this machine)
cd infra/terraform/aws
cp terraform.tfvars.example terraform.tfvars   # set eks_public_access_cidrs, region, etc.
terraform init                                  # providers pinned in versions.tf
terraform fmt -check -recursive
terraform validate
terraform plan  -out tfplan                     # NO AWS CREDENTIALS -> not run in this task
terraform apply tfplan                          # creates billable AWS resources (NOT run)

# 2. Capture outputs and fill the non-secret GitOps placeholders
cd ../../..
./scripts/cloud/render-gitops-aws.ps1 -Environment prod -DryRun
./scripts/cloud/render-gitops-aws.ps1 -Environment prod
git diff && git add deploy && git commit -m "chore(gitops): wire prod AWS endpoints"  # via PR

# 3. Bootstrap Argo CD and the app-of-apps (admin CIDR required)
aws eks update-kubeconfig --region us-east-1 --name edap-prod
helm repo add argo https://argoproj.github.io/argo-helm && helm repo update
helm upgrade --install argocd argo/argo-cd -n argocd --create-namespace \
  --version 10.20.12 -f deploy/gitops/argocd/install/argocd-values.yaml
kubectl apply -f deploy/gitops/argocd/projects/edap-project.yaml
kubectl apply -f deploy/gitops/argocd/root-apps/prod.yaml
# 4. Watch sync waves: external-secrets -> keda -> edap -> monitoring-secrets
#    -> monitoring -> alerts. Sync the edap app (or wait for automated sync).
argocd app get edap-root-prod
argocd app get edap-prod
argocd app get monitoring-prod
# 5. Verify: edap-secrets keys, ExternalSecret status, pods, PDBs, NetworkPolicies
kubectl -n edap get externalsecret,secret edap-secrets
kubectl -n monitoring get secret grafana-admin
kubectl -n edap get deploy,pdb,networkpolicy
kubectl -n edap get pods -o wide
# 6. Optional manual release: build images (push a tag) -> GitOps PR -> merge.
```

Staging uses `-Environment staging` and `deploy/gitops/argocd/root-apps/staging.yaml`;
dev uses `root-apps/dev.yaml` (kind + Compose, no Terraform/ESO).

Rollback: `argocd app rollback <app> <history-id>` or revert the Git commit
(Argo auto-syncs). Terraform: `terraform destroy` requires
`rds_deletion_protection=false`, `eks_deletion_protection=false` and (if
anything was pushed) empty ECR repos; S3 buckets need emptying first because
`force_destroy` is not enabled. Destroying the stack deletes MSK/RDS/Redis —
take final RDS snapshots (RDS `skip_final_snapshot=false` keeps a final
snapshot, `delete_automated_backups=false` retains automated backups).
`terraform destroy` was **not run**.

## 7. Static validation details (reproducible)

Tools (all under `I:\tools\cloud`, not `C:`):

| Tool | Version | Source |
| --- | --- | --- |
| terraform | 1.17.3 | releases.hashicorp.com zip |
| kubeconform | 0.8.0 | GitHub release (via proxy `127.0.0.1:21882`) |
| actionlint | 1.7.12 | GitHub release (via proxy) |
| kustomize | 5.8.3 | GitHub release (via proxy) |
| helm | 4.3.2 | already installed |
| providers | aws 6.75.0, random 3.9.1, tls 4.4.2 | cached in `I:\tools\cloud\mirror` / plugin cache |

Provider download note: `terraform init` through the proxy was slow/stalled
(179 MB AWS provider); the zip was fetched directly with curl, extracted into a
filesystem mirror (`I:/tools/cloud/mirror`) and `TF_CLI_CONFIG_FILE` pointed at
`I:/tools/cloud/terraformrc`, with `TF_DATA_DIR=I:/tools/cloud/tfdata/aws` and
`TF_PLUGIN_CACHE_DIR=I:/tools/cloud/terraform-plugin-cache`.

Exact commands and results:

```text
terraform fmt -check -recursive                         -> exit 0
terraform validate                                      -> Success! The configuration is valid.
helm lint deploy/helm/edap                              -> 1 chart(s) linted, 0 chart(s) failed
helm lint deploy/helm/edap -f deploy/helm/edap/values-prod.yaml -> 1 chart(s) linted, 0 chart(s) failed
helm template edap deploy/helm/edap -n edap             -> exit 0, 45655 bytes (existing chart)
helm template edap deploy/helm/edap -n edap -f deploy/helm/edap/values-prod.yaml -> exit 0, 57231 bytes
kubeconform -strict -summary -kubernetes-version 1.34.0 \
  -schema-location default \
  -schema-location 'I:/tools/cloud/cache/schemas/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json' \
  I:/tools/cloud/out/prod.yaml                          -> 42 resources, Valid 42, Invalid 0, Errors 0, Skipped 0

kustomize build --enable-helm --load-restrictor LoadRestrictionsNone deploy/gitops/overlays/prod    -> exit 0, 44 docs
kustomize build --enable-helm --load-restrictor LoadRestrictionsNone deploy/gitops/overlays/staging -> exit 0, 40 docs
kustomize build --enable-helm --load-restrictor LoadRestrictionsNone deploy/gitops/overlays/dev     -> exit 0, 27 docs
kubeconform -strict ... prod-overlay.yaml               -> 44 resources, Valid 44, Invalid 0
kubeconform -strict ... staging-overlay.yaml            -> 40 resources, Valid 40, Invalid 0
kubeconform -strict ... <16 apps + 3 roots + AppProject + 2 ExternalSecrets + 4 PrometheusRules>
                                                        -> 26 resources in 26 files, Valid 26, Invalid 0
actionlint -no-color .github/workflows/release.yml .github/workflows/ci.yml -> exit 0
python scripts/cloud/update_image_tags.py --values-file <copy of values-prod> --tag sha-<40> \
  --images gateway,aggregator,lag-exporter,tool-service,executor,fault-http,python
                                                        -> 7 tags updated; rerun "already at ..."; missing component -> exit 1
render-gitops-aws.ps1 -Environment prod -OutputsFile <synthetic outputs> -DryRun -> 5+1+2 tokens, exit 0
render-gitops-aws.ps1 -Environment prod -OutputsFile <synthetic> -RepoRoot <temp copy> -> files rewritten, exit 0
```

The CRD schemas for `argoproj.io/Application|AppProject`,
`external-secrets.io/ExternalSecret`, `monitoring.coreos.com/ServiceMonitor|PrometheusRule`
and `keda.sh/ScaledObject` were fetched from the CRDs-catalog into
`I:/tools/cloud/cache/schemas` and passed to kubeconform; built-in Kubernetes
resources used the default kubeconform 1.34 schema. `terraform plan` was not
run: there are no AWS credentials in this environment and the task forbids
creating cloud resources.

Overlay patch inspection (rendered prod; staging identical except replicas):

```text
edap-gateway/aggregator/lag-exporter/tool-service/executor:
  pod runAsNonRoot=true seccomp=RuntimeDefault
  container readOnlyRootFilesystem=true allowPrivilegeEscalation=false caps.drop=[ALL]
edap-mcp/agent-consumer/agent-api: same + volumes=[rag-cache, tmp(emptyDir)], mount /tmp
edap-executor: POSTGRES_DSN env keys=['name','valueFrom'] valueFrom.secretKeyRef={name: edap-secrets, key: POSTGRES_DSN}
plain Helm render (without overlay): DSN still the non-secret placeholder, PDB/NetworkPolicy/ExternalSecret present
```

## 8. Release pipeline (`release.yml`)

Triggers: push `main`, push tags `v*`, PRs touching image sources/Dockerfiles,
manual `workflow_dispatch` (optional `update_gitops`).

| Job | What it does |
| --- | --- |
| `meta` | lowercase GHCR prefix, `sha-<full sha>` tag, extra tag (`latest` on main, `v*` on tags, SHA on PR) |
| `build` (matrix: gateway, aggregator, lag-exporter, tool-service, executor, fault-http, python) | Buildx build; push on non-PR, load-only on PR; `provenance: true`; SBOM (Syft SPDX-JSON); Trivy scan gate on CRITICAL/HIGH (`ignore-unfixed`); artifacts upload; keyless cosign sign + verify (GitHub OIDC) |
| `vllm` | best-effort, non-blocking build/push/sign of `infra/images/vllm.Dockerfile` (thin upstream re-tag); skipped on PR |
| `smoke` | pulls published gateway/executor/python images; gateway `/healthz`; executor `/healthz` with Postgres 16 service + migrations mounted; Python imports (`edap.agent`, `edap.consumer`, `edap.api`); not run on PR |
| `gitops-tag-update` | rewrites image tags with `scripts/cloud/update_image_tags.py`: push to `main` → staging overlay values PR; tag `v*` → `values-prod.yaml` PR; branch `release/<env>-images-<short sha>`; never commits to `main` directly |
| `release` (tag `v*`) | downloads SBOM/SARIF artifacts and creates a GitHub Release with them |

Promotion model: **main → staging**, **tag → prod**, both through reviewed PRs.
Workflow permissions are least-privilege per job; third-party actions are pinned
to full commit SHAs (resolved 2026-12-19; tag in comment). No AWS credentials,
no cloud deploy step: Argo CD deploys from Git.

Required repository settings (documented in the workflow header too):

* Branch protection on `main`: PR required, no direct pushes, required checks
  from `CI` and `Release images`.
* `GITOPS_PR_TOKEN` (optional secret): fine-grained PAT / GitHub App token with
  `contents: write` + `pull-requests: write`, so the GitOps PR triggers CI. The
  fallback `GITHUB_TOKEN` still creates the PR but GITHUB_TOKEN-authored PRs do
  not trigger other workflows.
* Actions settings: allow GitHub Actions to create/approve pull requests when
  using `GITHUB_TOKEN`.
* GHCR packages: set visibility public after the first push (EKS nodes pull
  without `imagePullSecrets`) or add a pull-secret patch.
* Cosign verification expects repository identity
  `https://github.com/BOSS-Dominic/Event-Driven-Agent/...` (adjust if the repo
  is forked/renamed) and issuer `https://token.actions.githubusercontent.com`.
* Enable Dependabot for GitHub Actions to keep SHA pins fresh.

Everything in this pipeline is **unexecuted**; `actionlint` is the only
validation performed.

## 9. Gaps, risks and follow-ups (honest list)

**Not verified / not run**

1. No `terraform plan`/`apply`/`destroy`: no AWS credentials, no cloud resources.
   Provider attribute support was verified only by `terraform validate` and the
   provider schema; runtime behaviour (EKS addon versions, MSK Kafka 3.9.0
   availability, ElastiCache 7.1 `default.redis7`, RDS default minor, S3
   lifecycle transitions, KMS policy, `rds.force_ssl` on `pending-reboot`) is
   unverified against AWS. Check supported versions in your region first.
2. Argo CD was not installed in kind and no sync was observed. Sync-wave
   ordering, `ServerSideApply` behaviour for the upstream charts, CRD handling
   and ESO/Grafana secret projection are designed but untested end-to-end.
3. The three third-party Helm value files (`external-secrets`, `keda`,
   `kube-prometheus-stack`) were not rendered with `helm template`; keys were
   checked against the downloaded charts' `values.yaml`, but chart-value
   drift is possible. Run `helm template`/`helm lint` with those charts before
   the first sync. (The ESO `ClusterSecretStore` under `extraObjects` and the
   KEDA PDB shape were checked against their templates.)
4. Release workflow never ran: SBOM, Trivy, cosign, GHCR pushes, smoke test,
   PR creation and GitHub Release steps are unverified in CI. The Python tag
   updater and PowerShell renderer were tested locally with copies/synthetic
   outputs only.
5. Empty-cluster bootstrap order was not exercised (e.g. `arn:aws:iam` role
   creation, OIDC thumbprint data source during plan, EKS addon install after
   node group, MSK/RDS readiness times). `terraform apply` may take 30–60+
   minutes and needs retries on MSK.
6. SecurityContext/readOnlyRootFilesystem for the Python workloads is
   static-only; `/tmp` emptyDir and the existing `/tmp/rag` mount are
   overlapping paths. If a dependency needs a different writable path, relax
   that Deployment's patch.
7. Egress NetworkPolicy is an unverified production baseline (EKS VPC CNI
   behaviour for DNS/ClusterIP, kubelet probes, port-forward). Rollback is
   `networkPolicy.egress.enabled: false`.
8. No live validation of the `kafka-init` hook (`kafka-topics.sh` path/user in
   `apache/kafka:3.9.0`, RF 3 against 3 brokers, readOnlyRootFilesystem + JVM
   `/tmp`), nor of MSK auto-topic-creation being disabled/ignored.

**Known application constraints left as-is (out of scope: no Go/Python edits)**

9. **MSK auth/TLS**: Go clients speak plaintext only. MSK uses
   `TLS_PLAINTEXT` + unauthenticated, SG-restricted; port 9094 is ready for a
   future TLS client. **MSK Serverless (IAM-only) is not usable** until the Go
   broker layer supports SASL/IAM. Adding `client_authentication`/TLS to the
   Terraform is possible once the app supports it (SG rules for 9098 already
   added).
10. **Redis**: aggregator has no AUTH/TLS support → ElastiCache
    `transit_encryption_enabled=false`, no `auth_token`. At-rest encryption,
    Multi-AZ and SG isolation are on. Needs `REDIS_ADDR` URL/TLS handling in
    `internal/store/redis.go` before enabling in-transit encryption.
11. **Postgres**: `sslmode=require` encrypts but does not verify the RDS
    certificate; use `sslmode=verify-full` + RDS CA bundle once the image
    carries it. IAM database auth is off (executor only reads a password DSN).
12. **RAG index**: RAG is disabled/runs empty in prod (`ragAutoIngest: false`,
    `ragEnabled: false`) because the index/ONNX model is not baked into the
    image; enable only after providing a prebuilt index (init container/volume).
13. **vLLM**: no GPU node group, no NVIDIA device plugin and no vLLM Deployment
    in this package; only the image build (best-effort upstream re-tag) and
    LLM env through Secrets Manager. The agent needs an OpenAI-compatible
    `LLM_BASE_URL` (external API or separately deployed vLLM).
14. **Images**: chart has no `imagePullSecrets`; GHCR packages must be public.
    No ECR mirror automation (ECR repos + immutable tags + lifecycle exist;
    mirror manually or extend the workflow).
15. **Observability env**: the chart does not template `OTEL_*` env vars, so no
    `observability` values are injected; `external.prometheusURL` + the
    ServiceMonitors + alert rules are wired. Tempo/Loki are **not** deployed
    (buckets + IRSA roles provisioned; no apps/values shipped). MSK open
    monitoring is off by default; its metrics and the local `kafka-exporter`
    are not scraped in the cloud path (lag-exporter metrics are).
16. **Ingress/exposure**: no ingress controller or ALB controller is installed;
    `gateway`, `executor` and `agent-api` NetworkPolicies allow the
    `ingress-nginx` namespace (configurable) and Alertmanager/in-cluster
    callers only. Add an ingress app + DNS/TLS and adjust peers before exposing.
    Grafana is ClusterIP-only in prod (no ingress); port-forward or add values.
17. **Grafana dashboards** are not synced by GitOps (the dashboards/ConfigMaps
    live in `deploy/grafana/`, which mixes scripts and manifests and is not an
    Argo CD source); add a dashboard app or generate ConfigMaps in a dedicated
    directory. Grafana admin password is in Secrets Manager via ESO; Argo CD
    SSO/OIDC and paging (Alertmanager Platform/SLO routes → sink) are not
    configured — alerts other than `*Fault` go to the null receiver.
18. **Node autoscaling**: no cluster-autoscaler/Karpenter; managed node group
    min/desired/max only. **Backups**: RDS automated backups + final snapshot;
    the S3 backups bucket/IRSA role are reserved for a CronJob that is not
    shipped.
19. **Alerts app** syncs the whole `alerts/` directory, including
    `alerts/slo-rules.yaml` and `alerts/platform-rules.yaml` produced by other
    teammates (validated by kubeconform here, but review before the first prod
    sync). `alerts` is not modified by this work.
20. **Terraform lock file**: not committed. The local lock file only contained
    `windows_amd64` hashes (multi-platform `terraform providers lock` was
    interrupted by the wrap-up), so it was removed to avoid breaking Linux
    `terraform init`. Regenerate and commit:
    `terraform providers lock -platform=linux_amd64 -platform=windows_amd64`
    (add `darwin_arm64` if needed).
21. **Terraform state/destroy**: no remote backend is configured in the module
    (by design; add an S3+DynamoDB backend via `-backend-config` or a
    `backend.tf`). State contains generated secrets. S3 buckets have no
    `force_destroy`; empty them before destroy. `rds_deletion_protection` and
    `eks_deletion_protection` default to `true`.
22. **`--enable-helm` supply-chain risk**: Kustomize Helm inflation can execute
    repo content in the repo-server (see the CVE note in the tooling research);
    mitigate with branch protection/reviewed PRs, restricted repo write access,
    and no cloud credentials or IRSA role on the Argo CD repo-server.
23. **Other teammates' work**: the chart's `values.yaml`, `executor-rbac.yaml`
    and workloads may change concurrently (P0 real K8s executor). `values-prod.yaml`
    does not yet set the executor backend/policy/UI options from that work; add
    them (e.g. `executor.backend: kubernetes`, policy path, verify timeout,
    API token) once the chart values are final, and confirm the executor's RBAC
    template is enabled for prod (least privilege: `faults` namespace only).
24. **Kind cluster untouched**; no long-running jobs were left behind. Argo CD
    install in kind was optional and is not done.

## 10. Files added (working tree; no commits)

```text
infra/terraform/aws/{README.md,.gitignore,terraform.tfvars.example,versions.tf,providers.tf,variables.tf,data.tf,locals.tf,vpc.tf,ecr.tf,eks.tf,iam.tf,msk.tf,rds.tf,elasticache.tf,s3.tf,secrets.tf,outputs.tf}
infra/images/vllm.Dockerfile
deploy/helm/edap/templates/{pdb.yaml,networkpolicy.yaml,externalsecret.yaml}
deploy/helm/edap/values-prod.yaml
deploy/gitops/README.md
deploy/gitops/argocd/projects/edap-project.yaml
deploy/gitops/argocd/root-apps/{dev,staging,prod}.yaml
deploy/gitops/argocd/apps/{dev,staging,prod}/*.yaml  (16 files)
deploy/gitops/argocd/install/argocd-values.yaml
deploy/gitops/overlays/{dev,staging,prod}/kustomization.yaml
deploy/gitops/overlays/{prod,staging}/{storageclass-gp3.yaml,kafka-init-job.yaml}
deploy/gitops/overlays/dev/values.yaml
deploy/gitops/overlays/staging/values.yaml
deploy/gitops/values/external-secrets/{prod,staging}.yaml
deploy/gitops/values/keda/values.yaml
deploy/gitops/values/monitoring/kube-prometheus-stack-{prod,staging,dev}.yaml
deploy/gitops/cluster/monitoring-secrets/{prod,staging}/externalsecret-grafana.yaml
.github/workflows/release.yml
scripts/cloud/update_image_tags.py
scripts/cloud/render-gitops-aws.ps1
docs/cloud.md
```

Tools/caches/evidence scratch (not in the repo): `I:\tools\cloud\`
(`bin`, `mirror`, `cache`, `out`, `scripts`, `tfdata`), plus
`I:\tools\cloud\out\{prod,staging,dev}-overlay.yaml` and `prod.yaml`.
