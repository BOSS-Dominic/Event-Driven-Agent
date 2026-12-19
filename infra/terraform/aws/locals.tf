locals {
  name = "${var.project_name}-${var.environment}"

  # The stack is deliberately fixed at three AZs: MSK uses three brokers, one
  # per private subnet/AZ, and NAT gateways are spread the same way.
  azs = slice(data.aws_availability_zones.available.names, 0, 3)

  tags = {
    Project     = var.project_name
    Environment = var.environment
    Component   = "edap"
    ManagedBy   = "terraform"
    Repository  = "BOSS-Dominic/Event-Driven-Agent"
  }

  # EKS service CIDR. Kept fixed so the NetworkPolicy egress baseline in
  # deploy/helm/edap/values-prod.yaml can allow ClusterIP traffic (Kubernetes
  # API at 10.100.0.1, in-cluster Services). Must match
  # `kubernetes_network_config.service_ipv4_cidr`.
  service_cidr = "10.100.0.0/16"

  oidc_issuer = aws_eks_cluster.this.identity[0].oidc[0].issuer
  oidc_host   = replace(local.oidc_issuer, "https://", "")

  # Secrets Manager secret that External Secrets Operator syncs into the
  # `edap-secrets` Kubernetes Secret (edap/<environment>/app). The name is not
  # secret; the JSON value is.
  app_secret_name = "${var.project_name}/${var.environment}/app"

  # S3 buckets. Names include the account ID so they are globally unique.
  s3_buckets = {
    loki = {
      purpose         = "Loki log chunks (optional Loki app)"
      expiration_days = 30
      transition_days = null
    }
    tempo = {
      purpose         = "Tempo trace blocks (optional Tempo app)"
      expiration_days = 90
      transition_days = null
    }
    backups = {
      purpose         = "Database / disaster-recovery backups (backup CronJob is not shipped by this stack)"
      expiration_days = 365
      transition_days = 30
    }
  }

  # IRSA identities created by this stack. Each role trusts exactly one
  # Kubernetes ServiceAccount via the EKS OIDC provider (sub + aud conditions).
  # Keep these names in sync with:
  #   - deploy/gitops/values/external-secrets/<env>.yaml (ESO service account)
  #   - deploy/gitops/values/monitoring/<env>-loki.yaml and -tempo.yaml
  #   - docs/cloud.md (backup job)
  irsa_roles = {
    eso = {
      namespace       = "external-secrets"
      service_account = "external-secrets"
      description     = "External Secrets Operator: read the EDAP application secret from Secrets Manager"
    }
    ebs_csi = {
      namespace       = "kube-system"
      service_account = "ebs-csi-controller-sa"
      description     = "EBS CSI driver controller: manage EBS volumes for PersistentVolumes"
    }
    loki = {
      namespace       = "monitoring"
      service_account = "loki"
      description     = "Loki: read/write log chunks in the EDAP Loki S3 bucket"
    }
    tempo = {
      namespace       = "monitoring"
      service_account = "tempo"
      description     = "Tempo: read/write trace blocks in the EDAP Tempo S3 bucket"
    }
    backup = {
      namespace       = "edap"
      service_account = "edap-backup"
      description     = "Reserved for a database backup CronJob writing to the EDAP backups bucket (no job is shipped yet)"
    }
  }
}
