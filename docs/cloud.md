# Cloud-ready AWS package: IaC, GitOps, release pipeline and production baseline

Status: **cloud-ready package delivered and statically validated; nothing was
applied to AWS, Argo CD was not installed, and the release workflow was not run
on GitHub.** This page states exactly what was verified, how, and what remains
unverified or missing.

* 2026-12-19 (task-11): initial package — Terraform, GitOps, release workflow,
  production values, PDB/NetworkPolicy/ExternalSecret, docs. Committed by root
  as `466cbf1`.
* 2026-12-20 (task-15 follow-up): closed three task-11 gaps — all three
  third-party charts are now rendered with our values and kubeconform-validated;
  a multi-platform `.terraform.lock.hcl` is committed and verified through a
  clean registry `init -lockfile=readonly`; the P0-A real executor is wired
  into `values-prod.yaml` / staging (backend=kubernetes, OPA policy ConfigMap,
  `faults`-only RBAC, fail-closed API token from `edap-secrets`, optional
  webhook) with the `faults` namespace added to GitOps. Evidence:
  `eval/results/cloud-task15-followups.json` and `logs/cloud/task15/`
  (gitignored). The optional Argo CD-in-kind dry sync and ingress/ALB
  placeholder were skipped per wrap-up; the items marked **not run** below are
  deliberately not claimed. The cloud agent made no commits; the deliverables
  were reviewed and committed by the root (`466cbf1` for the base package,
  `76f6fdd` for the task-15 follow-ups).

## 1. Verification summary

| Area | What was checked | Result | Label |
| --- | --- | --- | --- |
| Terraform format | `terraform fmt -check -recursive` (v1.17.3) | exit 0 | **verified-static** |
| Terraform config | `terraform validate` with providers aws 6.75.0, random 3.9.1, tls 4.4.2 | `Success! The configuration is valid.` | **verified-static** |
| Terraform lock file | `terraform providers lock -platform=linux_amd64 -platform=windows_amd64`; clean registry `init -backend=false -lockfile=readonly`; `validate` | lock has 2×h1 + zh hashes per provider; registry init exit 0 (lock unmodified); validate success | **verified-static** |
| Terraform plan/apply | `aws` provider credentials, EKS/MSK/RDS/Redis creation | **not run** — no AWS credentials, no resources created | **not-run** |
| Helm chart lint | `helm lint` (v4.3.2) with default values and `values-prod.yaml` | `0 chart(s) failed` (both) | **verified-static** |
| Helm render | `helm template` default (46,335 bytes) and with `values-prod.yaml` (75,101 bytes) | exit 0 | **verified-static** |
| Rendered manifests | `kubeconform` v0.8.0 `-strict -kubernetes-version 1.34.0` on raw prod chart render: 46 resources incl. PDB, NetworkPolicy, ExternalSecret, ScaledObject, ServiceMonitor, executor RBAC/policy | 46 valid / 0 invalid / 0 errors | **verified-static** |
| GitOps overlays | `kustomize build --enable-helm --load-restrictor LoadRestrictionsNone` (kustomize v5.8.3 + helm v4.3.2) | prod 49 docs, staging 45 docs, dev 27 docs; all exit 0 | **verified-static** |
| Overlay output | `kubeconform -strict` on prod overlay (49), staging overlay (45), dev overlay (27) | 49/49, 45/45, 27/27 valid | **verified-static** |
| Overlay patches | Inspected rendered Deployments/objects: pod+container securityContext, `/tmp` emptyDir for Python, executor DSN/token/webhook secretKeyRefs, `faults` Namespace + Role/RoleBinding, remediation-policy ConfigMap, 18 envs no duplicates | applied as intended (details in §7) | **verified-static** |
| Executor real mode (P0-A) | Render prod/staging overlays with executor-real keys; inspect RBAC target namespace, env, mounts; check chart defaults stay simulated; policy copy sync | Role/RoleBinding in `faults`, SA/ConfigMap in `edap`; backend=kubernetes; token non-optional; default render has no executor RBAC and `EXECUTOR_BACKEND=simulated`; rego copies match | **verified-static** |
| Argo CD manifests | `kubeconform -strict` on 26 resources: AppProject, 3 root apps, 13 child apps, 2 Grafana ExternalSecrets, 4 `alerts/*.yaml` PrometheusRules | 26/26 valid | **verified-static** |
| Argo CD install + sync | Install Argo CD in kind, apply project/root app, observe sync waves | **not run** — skipped at wrap-up; no kind changes made | **not-run** |
| ESO chart 2.15.0 + values | `helm template` + `helm lint` + `kubeconform -strict` on prod and staging values | prod/staging: 46 docs, 21 valid, 0 errors, 25 upstream CRDs skipped; lint 0 failed; IRSA SA + ClusterSecretStore + PDB verified in render | **verified-static** |
| KEDA chart 2.21.2 + values | `helm template` + `helm lint` + `kubeconform -strict` on shared values | 29 docs, 23 valid, 0 errors, 6 CRDs skipped; lint 0 failed | **verified-static** |
| kube-prometheus-stack 96.8.2 + values | `helm template --include-crds` + `helm lint` (prod) + `kubeconform -strict` on prod/staging/dev values | prod 137 docs (127 valid), staging 137 (127), dev 138 (128), 0 errors, 10 CRDs skipped each; Prometheus/Alertmanager/Grafana wiring inspected | **verified-static** |
| CRD bodies | kubeconform cannot validate `CustomResourceDefinition` (no schema in default/catalog); structural check instead | 86/86 CRDs across 6 renders have apiVersion/kind/metadata.name/spec.group/spec.names.kind/spec.versions | **verified-static** (structure only) |
| Release workflow | `actionlint` v1.7.12 on `release.yml` + `ci.yml` | exit 0, no findings | **verified-static** |
| Release workflow execution | Build/push/SBOM/Trivy/cosign/PR/smoke on GitHub runners | **not run** — workflow has not been triggered on a tag/branch yet; SBOM/scan/sign/smoke steps therefore unverified in CI | **not-run** |
| Image-tag updater | `scripts/cloud/update_image_tags.py` on copies of prod/staging values | 7/7 tags rewritten, rerun idempotent, unknown/missing component exits 1 | **verified-local** (script logic only) |
| GitOps placeholder renderer | `scripts/cloud/render-gitops-aws.ps1` with a **synthetic** `terraform output -json` fixture, `-DryRun` and a temp repo copy | 5+1+2 tokens replaced, no real placeholders left; actual `terraform output` unavailable without apply | **verified-local** (synthetic outputs) |
| YAML syntax | `yaml.safe_load_all` over 43 new YAML files | 40 plain YAML parse; the 3 Helm templates are intentionally not plain YAML (validated by `helm lint/template` and kubeconform) | **verified-static** |
| Cloud resources | AWS account touched | **none** | **not-run** |

Environment: Terraform, kubeconform, actionlint, kustomize, the AWS provider
zip, chart tarballs and caches were placed on `I:` (`I:\tools\cloud\...`), not
on `C:`. No secrets from `.env` were read or printed.

## 2. What was delivered

```
infra/terraform/aws/            AWS reference stack (19 files)
  versions.tf providers.tf variables.tf data.tf locals.tf
  vpc.tf ecr.tf eks.tf iam.tf msk.tf rds.tf elasticache.tf
  s3.tf secrets.tf outputs.tf .gitignore terraform.tfvars.example
  .terraform.lock.hcl           NEW multi-platform lock (linux_amd64 + windows_amd64)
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
  overlays/{dev,staging,prod}/            kustomize + helm inflation, security patches, executor secret patches
    (prod|staging): storageclass-gp3.yaml, kafka-init-job.yaml, faults-namespace.yaml
    dev: values.yaml
  values/external-secrets/{staging,prod}.yaml
  values/keda/values.yaml
  values/monitoring/kube-prometheus-stack-{dev,staging,prod}.yaml
  cluster/monitoring-secrets/{staging,prod}/externalsecret-grafana.yaml
.github/workflows/release.yml   GHCR build/push, SBOM, Trivy, cosign, GitOps PR, smoke, release
scripts/cloud/update_image_tags.py
scripts/cloud/render-gitops-aws.ps1
docs/cloud.md                   this file
eval/results/cloud-task15-followups.json   machine-readable evidence for the task-15 follow-up
logs/cloud/task15/              gitignored renders + kubeconform/inspection logs (evidence)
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
* Within the edap app, the `faults` Namespace is wave `-30` (so the executor's
  `faults`-scoped Role/RoleBinding can be created), the gp3 StorageClass is
  wave `-20`, the ExternalSecret is wave `-1`, and the Kafka topic-init Job is
  an Argo CD `Sync` hook at wave `-5`.
* **P0-A real remediation** is enabled in prod and staging (dev stays on the
  chart's simulated default). The edap app renders: executor ServiceAccount
  `edap-executor` + remediation-policy ConfigMap in `edap`, Role/RoleBinding
  `edap-executor` in `faults`, and the executor Deployment with
  `EXECUTOR_BACKEND=kubernetes`, policy path `/etc/edap/policies/remediation.rego`,
  `EXECUTOR_ALLOWED_NAMESPACES=faults`, `EXECUTOR_VERIFY_TIMEOUT=60s`, and the
  `POSTGRES_DSN` / `EXECUTOR_API_TOKEN` / optional `EXECUTOR_NOTIFY_WEBHOOK_URL`
  secretKeyRefs. The overlay patches override the chart's optional token
  reference to `optional: false` (fail closed). The `faults` namespace is created
  with Pod Security `baseline`; no demo fault workloads are synced (deploy your
  own remediation targets there). The executor's approval console is `GET /ui`;
  there is no separate UI flag — the token protects `/ui`, `GET /actions`,
  `/audit` and `POST approve|reject`. The prod/staging overlays deliberately do
  **not** set a top-level kustomize `namespace: edap`, because that transformer
  would rename the `faults` Namespace to `edap` and break the Role binding.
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
        │                          (in edap overlay, wave -1)       POSTGRES_DSN, TOOL_API_KEY, GRAFANA_ADMIN_PASSWORD,
        │                                                         │  executorApiToken, LLM_* (+ extras)
        │                                   executor POSTGRES_DSN ──► secretKeyRef (overlay patch, not optional)
        │                                   executor EXECUTOR_API_TOKEN ──► secretKeyRef executorApiToken (overlay, not optional)
        │                                   executor EXECUTOR_NOTIFY_WEBHOOK_URL ──► secretKeyRef executorNotifyWebhookUrl (overlay, optional)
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
* Real remediation (P0-A) in prod/staging: `executor.backend: kubernetes`,
  `rbac.create: true` (`targetNamespace: faults`), policy ConfigMap from
  `files/policies/remediation.rego` (identical sha256 to
  `deploy/policies/remediation.rego`), `allowedNamespaces: faults`,
  `verifyTimeout: 60s`, `verifyPollInterval: 250ms`, `autoApprove: false`.
  Secrets: `EXECUTOR_API_TOKEN` from `edap-secrets/executorApiToken` (random
  40-char token generated by Terraform; overlay makes the ref non-optional),
  optional `EXECUTOR_NOTIFY_WEBHOOK_URL` from
  `edap-secrets/executorNotifyWebhookUrl` (add via Terraform
  `extra_app_secret_values` or Secrets Manager; absent = notifications off; the
  chart itself only supports an inline webhook value, so the overlay injects
  the secret-backed env). The chart defaults remain `simulated` /
  `rbac.create: false` and a default `helm template` contains no executor RBAC
  or policy ConfigMap (verified: 27 docs, `EXECUTOR_BACKEND=simulated`).
  **Not live-tested**: policy evaluation, real API writes, RBAC enforcement,
  token auth and approval UI/notify against a cluster; only the kind drills
  from `docs/remediation.md` exercised the backend locally.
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
terraform init                                  # providers pinned in versions.tf + .terraform.lock.hcl
terraform fmt -check -recursive
terraform validate
terraform plan  -out tfplan                     # NO AWS CREDENTIALS -> not run in this task
terraform apply tfplan                          # creates billable AWS resources (NOT run)
# NOTE: the committed lock verifies against registry packages (clean registry
# init -lockfile=readonly was tested). The I:\tools\cloud filesystem mirror was
# a download-speed workaround only; plain `terraform init` is the supported path.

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
# 5b. P0-A real remediation: RBAC scope + token-protected approval API/UI
kubectl get ns faults
kubectl -n faults get role,rolebinding edap-executor -o wide
kubectl auth can-i patch deployments -n faults --as=system:serviceaccount:edap:edap-executor        # yes
kubectl auth can-i patch deployments -n kube-system --as=system:serviceaccount:edap:edap-executor   # no
TOKEN="$(kubectl -n edap get secret edap-secrets -o jsonpath='{.data.executorApiToken}' | base64 -d)"  # do not echo
kubectl -n edap port-forward svc/edap-executor 18070:18070 >/dev/null 2>&1 &
curl -fsS -H "Authorization: Bearer ${TOKEN}" http://127.0.0.1:18070/ui >/dev/null && echo "UI ok with token"
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:18070/actions    # expect 401 without token
# Optional notify webhook: add key `executorNotifyWebhookUrl` in Secrets Manager
# (or Terraform extra_app_secret_values) with a Slack-compatible URL; ESO syncs
# it into edap-secrets and the overlay injects EXECUTOR_NOTIFY_WEBHOOK_URL.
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

Task-11 baseline results (kept for history; current numbers after task-15 are
in the next block):

```text
terraform fmt -check -recursive                         -> exit 0
terraform validate                                      -> Success! The configuration is valid.
helm lint deploy/helm/edap [-f values-prod.yaml]        -> 1 chart(s) linted, 0 chart(s) failed
helm template edap deploy/helm/edap -n edap [-f values-prod.yaml] -> exit 0
kubeconform -strict ... prod.yaml                       -> 42 resources, Valid 42 (pre executor-real)
kustomize build --enable-helm --load-restrictor LoadRestrictionsNone overlay -> exit 0
actionlint -no-color .github/workflows/release.yml .github/workflows/ci.yml -> exit 0
update_image_tags.py (+ copies): 7 tags updated, idempotent, missing component -> exit 1
render-gitops-aws.ps1 (-DryRun / temp repo copy, synthetic outputs): 5+1+2 tokens, exit 0
```

Task-15 follow-up results (2026-12-20; current tree):

```text
# Terraform lock (multi-platform) + verification
terraform providers lock -platform=linux_amd64 -platform=windows_amd64   -> exit 0 (323.4s)
  aws 6.75.0: 2 h1 + 16 zh hashes; random 3.9.1: 2 h1 + 13 zh; tls 4.4.2: 2 h1 + 13 zh
# clean registry install, lock read-only:
TF_DATA_DIR=I:/tools/cloud/tfdata/aws-regtest terraform init -backend=false -input=false -lockfile=readonly
  -> exit 0; installed aws 6.75.0 + random 3.9.1 + tls 4.4.2 (signed by HashiCorp); lock unmodified
terraform validate (registry-installed providers)       -> Success! The configuration is valid.
terraform fmt -check -recursive                         -> exit 0

# Third-party charts rendered with our values (helm v4.3.2)
helm template external-secrets <eso-2.15.0> -n external-secrets -f values/external-secrets/prod.yaml
  -> exit 0, 46 docs (2,082,312 B); kubeconform: 21 valid, 0 invalid/errors, 25 CRDs skipped
helm template external-secrets ... -f values/external-secrets/staging.yaml -> same counts
helm lint <eso-2.15.0> -f values/external-secrets/prod.yaml -> 0 failed
helm template keda <keda-2.21.2> -n keda -f values/keda/values.yaml
  -> exit 0, 29 docs (808,172 B); kubeconform: 23 valid, 6 CRDs skipped; lint 0 failed
helm template monitoring <kps-96.8.2> -n monitoring -f values/monitoring/kube-prometheus-stack-{prod|staging|dev}.yaml --include-crds
  -> exit 0; docs 137 / 137 / 138 (5.46 MB each)
  -> kubeconform: prod 127 valid, staging 127 valid, dev 128 valid; 10 CRDs skipped each; 0 invalid/errors
helm lint <kps-96.8.2> -f values/monitoring/kube-prometheus-stack-prod.yaml -> 0 failed
# CRDs skipped by kubeconform (no CRD schema available); structural check: 86/86 OK
# (25+25 ESO, 6 KEDA, 10+10+10 KPS)

# EDAP chart with executor-real keys
helm lint deploy/helm/edap                             -> 0 failed
helm lint deploy/helm/edap -f deploy/helm/edap/values-prod.yaml -> 0 failed
helm lint deploy/helm/edap -f deploy/gitops/overlays/staging/values.yaml -> 0 failed
helm template edap deploy/helm/edap -n edap -f values-prod.yaml -> exit 0, 75,101 B; kubeconform 46/46 valid
helm template edap deploy/helm/edap -n edap (defaults) -> exit 0, 46,335 B; 27 docs; backend=simulated, no RBAC/policy

# GitOps overlays
kustomize build --enable-helm --load-restrictor LoadRestrictionsNone deploy/gitops/overlays/prod    -> 49 docs (71,942 B)
kustomize build --enable-helm --load-restrictor LoadRestrictionsNone deploy/gitops/overlays/staging -> 45 docs (69,563 B)
kustomize build --enable-helm --load-restrictor LoadRestrictionsNone deploy/gitops/overlays/dev     -> 27 docs (39,686 B)
kubeconform -strict: prod-overlay 49/49, staging-overlay 45/45, dev-overlay 27/27 valid
kubeconform -strict: 26 Argo CD apps/root/AppProject + 2 Grafana ExternalSecrets + 4 alerts -> 26/26 valid
actionlint release.yml + ci.yml -> exit 0
```

Kubeconform schema sources: CRD-catalog JSON schemas cached under
`I:/tools/cloud/cache/schemas` (`argoproj.io/Application|AppProject`,
`external-secrets.io/ExternalSecret|ClusterSecretStore`,
`monitoring.coreos.com/Prometheus|Alertmanager|PrometheusRule|ServiceMonitor|PodMonitor|Probe|ThanosRuler|AlertmanagerConfig|PrometheusAgent|ScrapeConfig`,
`keda.sh/ScaledObject`); built-in Kubernetes 1.34 schemas from
`yannh/kubernetes-json-schema` were fetched through `https://gh-proxy.com/`
because `raw.githubusercontent.com` was unreachable during the task-15 run
(`-schema-location default` hung; not a manifest problem). kubeconform has no
`CustomResourceDefinition` schema in either source, so CRDs are skipped and
checked structurally instead.

Overlay patch inspection (rendered prod; staging identical except replicas):

```text
edap-gateway/aggregator/lag-exporter/tool-service/executor:
  pod runAsNonRoot=true seccomp=RuntimeDefault
  container readOnlyRootFilesystem=true allowPrivilegeEscalation=false caps.drop=[ALL]
edap-mcp/agent-consumer/agent-api: same + volumes=[rag-cache, tmp(emptyDir)], mount /tmp
edap-executor:
  serviceAccountName=edap-executor
  EXECUTOR_BACKEND=kubernetes, EXECUTOR_POLICY_PATH=/etc/edap/policies/remediation.rego,
  EXECUTOR_ALLOWED_NAMESPACES=faults, EXECUTOR_VERIFY_TIMEOUT=60s, EXECUTOR_VERIFY_POLL_INTERVAL=250ms,
  EXECUTOR_AUTO_APPROVE=false
  POSTGRES_DSN -> secretKeyRef edap-secrets/POSTGRES_DSN (optional unset)
  EXECUTOR_API_TOKEN -> secretKeyRef edap-secrets/executorApiToken optional=false
  EXECUTOR_NOTIFY_WEBHOOK_URL -> secretKeyRef edap-secrets/executorNotifyWebhookUrl optional=true
  envs=18 no duplicate names; volumes=[migrations, remediation-policy]; both mounted read-only
ServiceAccount edap/edap-executor; ConfigMap edap/edap-remediation-policy;
Role faults/edap-executor + RoleBinding faults/edap-executor (subject SA edap/edap-executor);
Namespace faults (wave -30, Pod Security enforce=baseline audit/warn=restricted);
namespaced resources without namespace: []; namespaces used: edap=43, faults=2
plain Helm render (without overlay): DSN still the non-secret placeholder,
PDB/NetworkPolicy/ExternalSecret present, no faults Namespace, RBAC in faults, token ref optional:true
```

kube-prometheus-stack wiring inspected in the rendered prod output:
Prometheus replicas=2, retention=15d/40GB, PVC gp3 50Gi,
serviceMonitorSelector `{matchLabels: {release: monitoring}}` (matches the edap
ServiceMonitors), ruleSelector `{}`; Alertmanager replicas=2, PVC gp3 10Gi,
config Secret `alertmanager-monitoring-kube-prometheus-alertmanager` routes the
8 `*Fault` alertnames to `http://edap-gateway.edap.svc.cluster.local:18000/webhook`
and everything else to `null`; Grafana takes admin user/password from
`grafana-admin` (`admin-user`/`admin-password`), persistence PVC, ingress off.

`terraform plan` was not run: there are no AWS credentials in this environment
and the task forbids creating cloud resources. `kubeconform` on the default
schema originally required the `gh-proxy.com` mirror; see the note above.

Mirror caveat for Terraform: `terraform init` from the local unpacked
filesystem mirror (`I:/tools/cloud/mirror`) does **not** match the committed
lock's hashes (unpacked-mirror package layout differs from registry package
hashing). The lock was verified with a clean registry `init -lockfile=readonly`
and `validate`; use plain `terraform init` from the registry (or regenerate the
lock with `terraform providers lock -fs-mirror ...` if you must stay offline).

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
   by Argo CD and ESO/Grafana secret projection are designed and the manifests
   render, but remain untested end-to-end. The optional Argo CD-in-kind dry
   sync was skipped at wrap-up (the third-party charts **were** rendered and
   validated statically — see task-15 rows in §1 and §7).
3. **Closed in task-15**: ESO 2.15.0, KEDA 2.21.2 and kube-prometheus-stack
   96.8.2 are rendered with our values and kubeconform-validated (127/127
   non-CRD KPS resources, 23/23 KEDA, 21/21 ESO per env; CRDs skipped and
   structurally checked). Remaining caveat: kubeconform cannot validate CRD
   bodies and the renders are not a substitute for a live sync; `values.yaml`
   drift in upstream charts after a version bump still needs a re-render
   (`helm template` + kubeconform, commands in §7).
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
20. **Terraform lock file — closed in task-15**: `infra/terraform/aws/.terraform.lock.hcl`
    now tracks `linux_amd64` + `windows_amd64` (2 `h1:` hashes per provider plus
    registry `zh:` hashes: aws 16, random 13, tls 13) and passed a clean registry
    `init -backend=false -lockfile=readonly` + `validate`. Caveats: (a) no
    `darwin_arm64` hashes — add with `terraform providers lock -platform=darwin_arm64`
    if macOS contributors need them; (b) the local unpacked filesystem mirror
    does not hash-match the lock, so use registry `terraform init` (the mirror
    was only a download-speed workaround); (c) addon/provider-region runtime
    behaviour still needs a real `plan`/`apply`.
21. **Terraform state/destroy**: no remote backend is configured in the module
    (by design; add an S3+DynamoDB backend via `-backend-config` or a
    `backend.tf`). State contains generated secrets. S3 buckets have no
    `force_destroy`; empty them before destroy. `rds_deletion_protection` and
    `eks_deletion_protection` default to `true`.
22. **`--enable-helm` supply-chain risk**: Kustomize Helm inflation can execute
    repo content in the repo-server (see the CVE note in the tooling research);
    mitigate with branch protection/reviewed PRs, restricted repo write access,
    and no cloud credentials or IRSA role on the Argo CD repo-server.
23. **Executor-real keys — closed in task-15, with caveats**: `values-prod.yaml`
    and the staging values now set `backend: kubernetes`, `policyPath`,
    `allowedNamespaces: faults`, `verifyTimeout: 60s`, `verifyPollInterval: 250ms`,
    `rbac.create: true` (`targetNamespace: faults`), `apiTokenSecretKey:
    executorApiToken`, and `autoApprove: false`. Terraform generates
    `executorApiToken` into `edap/<env>/app`; the overlay makes the
    `EXECUTOR_API_TOKEN` ref non-optional and injects the optional
    `EXECUTOR_NOTIFY_WEBHOOK_URL` from `executorNotifyWebhookUrl`; the overlay
    adds the `faults` Namespace and `faults` is in the AppProject destinations.
    Remaining: (a) no demo workloads are synced into `faults`, so cloud
    remediation has nothing to act on until you deploy targets there;
    (b) Executor real-mode, OPA policy, RBAC (`kubectl auth can-i`), approval
    UI, token auth and notify were **not** live-tested in a cluster — only
    statically rendered; the kind drills in `docs/remediation.md` exercised the
    backend locally before this wiring; (c) the token is a shared bearer token
    (no per-operator identity/SSO) and rotation means rotating the secret,
    letting ESO refresh, and restarting executor pods; (d) the chart only
    supports an inline notify webhook value, so the secret-backed env is an
    overlay addition — keep `executor.notifyWebhookURL` empty in values;
    (e) the chart's `values.yaml`/`executor-rbac.yaml` are still owned by the
    executor stream; if their key names change, update `values-prod.yaml` and
    the overlay patch and re-render; (f) no NetworkPolicy is applied in
    `faults` (outside the chart namespace) and no ingress/ALB is shipped for
    the approval UI (port-forward or bring your own ingress).
24. **Kind cluster untouched**; no long-running jobs were left behind. Argo CD
    install in kind, the dry sync and the optional ingress/ALB placeholder were
    skipped (task-15 wrap-up).
25. **kubeconform coverage**: `CustomResourceDefinition` bodies are skipped by
    kubeconform (no CRD schema in the default or CRDs-catalog source); 86 CRDs
    were structurally checked instead. Default Kubernetes schemas had to be
    fetched through `https://gh-proxy.com/` because `raw.githubusercontent.com`
    was unreachable during the task-15 run; this is a network workaround, not a
    manifest issue.
26. **Notify webhook / approval auth**: `EXECUTOR_NOTIFY_WEBHOOK_URL` is
    injected by the overlay from the optional `executorNotifyWebhookUrl` key;
    add it via Terraform `extra_app_secret_values` (sensitive) or Secrets
    Manager. There is no Slack signature validation or retry configuration on
    the executor side (app behavior, unchanged). The approval token is shared
    and has no expiry/rotation automation.
27. **Faults namespace**: created with Pod Security `baseline`; no
    NetworkPolicy/ResourceQuota/LimitRange is applied there. Deploy the
    workloads the agent should remediate separately and review their security
    posture (the OPA policy allows only the `faults` namespace and the three
    supported operations with bounded replicas/resources).
28. **`faults` Namespace ownership**: it is created by the edap overlay
    (`faults-namespace.yaml`); if your platform team already owns that
    namespace, remove it from the overlay resources and keep the AppProject
    destination.

## 10. Files added (committed by root: `466cbf1`, task-15 follow-ups `76f6fdd`)

```text
infra/terraform/aws/{README.md,.gitignore,terraform.tfvars.example,versions.tf,providers.tf,variables.tf,data.tf,locals.tf,vpc.tf,ecr.tf,eks.tf,iam.tf,msk.tf,rds.tf,elasticache.tf,s3.tf,secrets.tf,outputs.tf}
infra/terraform/aws/.terraform.lock.hcl                  NEW (task-15)
infra/images/vllm.Dockerfile
deploy/helm/edap/templates/{pdb.yaml,networkpolicy.yaml,externalsecret.yaml}
deploy/helm/edap/values-prod.yaml                        updated in task-15 (executor-real keys)
deploy/gitops/README.md
deploy/gitops/argocd/projects/edap-project.yaml          updated in task-15 (+faults destination)
deploy/gitops/argocd/root-apps/{dev,staging,prod}.yaml
deploy/gitops/argocd/apps/{dev,staging,prod}/*.yaml  (16 files)
deploy/gitops/argocd/install/argocd-values.yaml
deploy/gitops/overlays/{dev,staging,prod}/kustomization.yaml
deploy/gitops/overlays/{prod,staging}/{storageclass-gp3.yaml,kafka-init-job.yaml}
deploy/gitops/overlays/{prod,staging}/faults-namespace.yaml   NEW (task-15)
deploy/gitops/overlays/dev/values.yaml
deploy/gitops/overlays/staging/values.yaml               updated in task-15 (executor-real keys)
deploy/gitops/values/external-secrets/{prod,staging}.yaml
deploy/gitops/values/keda/values.yaml
deploy/gitops/values/monitoring/kube-prometheus-stack-{prod,staging,dev}.yaml
deploy/gitops/cluster/monitoring-secrets/{prod,staging}/externalsecret-grafana.yaml
.github/workflows/release.yml
scripts/cloud/update_image_tags.py
scripts/cloud/render-gitops-aws.ps1
docs/cloud.md
eval/results/cloud-task15-followups.json                 NEW (task-15 evidence)
logs/cloud/task15/                                       gitignored renders + logs
```

Task-15 also modified `infra/terraform/aws/secrets.tf` (adds `executorApiToken`)
and `infra/terraform/aws/terraform.tfvars.example` (documents
`executorNotifyWebhookUrl`). Existing chart templates, Go/Python, compose,
alerts and README/roadmap were not touched.

Tools/caches/evidence scratch (not in the repo): `I:\tools\cloud\`
(`bin`, `mirror`, `cache`, `out`, `scripts`, `tfdata`), plus
`I:\tools\cloud\out\{prod,staging,dev}-overlay.yaml` and `prod.yaml`.
