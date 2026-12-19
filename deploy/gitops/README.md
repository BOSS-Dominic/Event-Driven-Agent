# EDAP GitOps (Argo CD app-of-apps)

Declarative deployment of the EDAP platform on AWS EKS, plus a dev overlay for
the local kind + Compose stack. One Argo CD instance per environment; the root
Application creates the child Applications (app-of-apps), which sync in waves.

> **Status: manifests rendered/validated locally; Argo CD was not installed and
> no cluster sync was run** (work paused). `kustomize build --enable-helm
> --load-restrictor LoadRestrictionsNone` renders all three overlays (prod 44
> docs, staging 40, dev 27) and `kubeconform -strict` validates 44/44, 40/40
> and 26/26 Argo CD/app/alerts manifests. Third-party chart value files were
> not rendered with `helm template` (chart keys checked against `values.yaml`).
> See [`docs/cloud.md`](../../docs/cloud.md) for the exact evidence and gaps.

## Layout

```text
argocd/
  projects/edap-project.yaml        AppProject: repo, 4 Helm repos, destinations, cluster-resource allow-list
  root-apps/{dev,staging,prod}.yaml App-of-apps root -> argocd/apps/<env>
  apps/<env>/                       edap, alerts, keda, monitoring (+ external-secrets, monitoring-secrets on staging/prod)
  install/argocd-values.yaml        Argo CD Helm values incl. required kustomize.buildOptions
overlays/<env>/                     Kustomize overlay that inflates deploy/helm/edap
  prod/  kustomization + values-prod.yaml (chart) + storageclass-gp3 + kafka-init-job + security/DSN patches
  staging/ kustomization + values.yaml + same resources/patches
  dev/   kustomization + values.yaml (kind/Compose, no ESO/AWS)
values/
  external-secrets/{prod,staging}.yaml  ESO IRSA SA + ClusterSecretStore (extraObjects)
  keda/values.yaml                      KEDA 2.21.2 (shared)
  monitoring/kube-prometheus-stack-{dev,staging,prod}.yaml
cluster/monitoring-secrets/{prod,staging}/externalsecret-grafana.yaml
```

## Sync waves and secrets

| Wave | App | Notes |
| --- | --- | --- |
| −30 | `external-secrets-<env>` | ESO 2.15.0 + `ClusterSecretStore` `aws-secrets-manager` |
| −25 | `keda-<env>` | KEDA 2.21.2; provides the ScaledObject CRD |
| −20 | `edap-<env>` | Kustomize overlay → Helm chart (`values-prod.yaml`), StorageClass gp3, kafka-init Sync hook, securityContext + DSN patches |
| −15 | `monitoring-secrets-<env>` | Grafana admin ExternalSecret (creates the `monitoring` namespace) |
| −10 | `monitoring-<env>` | kube-prometheus-stack 96.8.2, release name `monitoring` |
| −5 | `alerts-<env>` | `alerts/` PrometheusRules (existing fault/Kafka rules + platform/SLO rules) |

`edap` includes an `ExternalSecret` (wave −1) that materialises
`edap-secrets` from Secrets Manager `edap/<env>/app`. The executor's
`POSTGRES_DSN` is patched to `secretKeyRef` (not optional → fail closed); the
existing chart secret refs pick up `TOOL_API_KEY` and `LLM_*`.
`monitoring-secrets` projects `GRAFANA_ADMIN_PASSWORD` into `grafana-admin`.

## Bootstrap (not executed; full runbook in docs/cloud.md §6)

```bash
# 1. Terraform apply + fill non-secret placeholders:
./scripts/cloud/render-gitops-aws.ps1 -Environment prod

# 2. Argo CD (needs --enable-helm + load-restrictor override in argocd-cm):
helm repo add argo https://argoproj.github.io/argo-helm && helm repo update
helm upgrade --install argocd argo/argo-cd -n argocd --create-namespace \
  --version 10.20.12 -f deploy/gitops/argocd/install/argocd-values.yaml

# 3. Project + root app-of-apps:
kubectl apply -f deploy/gitops/argocd/projects/edap-project.yaml
kubectl apply -f deploy/gitops/argocd/root-apps/prod.yaml
argocd app get edap-root-prod
```

Images: the release workflow opens a PR that rewrites the immutable SHA tags in
`deploy/helm/edap/values-prod.yaml` (tag `v*`) or
`deploy/gitops/overlays/staging/values.yaml` (push to `main`). Merging the PR is
the deployment approval; Argo CD auto-syncs. No cloud credentials are used by
the workflow; Argo CD deploys from Git.

## Rendering locally

```bash
kustomize build --enable-helm --load-restrictor LoadRestrictionsNone deploy/gitops/overlays/prod
helm template edap deploy/helm/edap -n edap -f deploy/helm/edap/values-prod.yaml   # chart only; placeholders remain
```

`helm template` alone does **not** apply the overlay's DSN secret patch or
security patches; always deploy through the overlay (Argo CD does this).

## Bootstrap dependencies not shipped here

* Ingress controller (e.g. ingress-nginx) or ALB controller for external
  access to gateway/executor/agent-api — NetworkPolicies allow the
  `ingress-nginx` namespace by default; add your ingress namespace or peers.
* Loki/Tempo apps: S3 buckets + IRSA roles are provisioned by Terraform, no
  chart values/apps are included (S3-based logs/traces are a documented gap).
* Grafana dashboards: not synced here (see docs/cloud.md §9).
* Argo CD SSO/OIDC, paging sink, notifications: not configured.

## Rollback

`argocd app rollback <app> <history-id>`, or revert the Git commit (auto-sync
reverts the cluster). For NetworkPolicy issues set `networkPolicy.enabled:
false` or `networkPolicy.egress.enabled: false` and sync; for the executor DSN
patch, revert the overlay change (never put a password in values).
