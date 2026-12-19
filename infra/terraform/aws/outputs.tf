# Outputs are grouped by consumer:
#   * humans / runbook: cluster, endpoints, secret name, role ARNs
#   * scripts/cloud/render-gitops-aws.ps1: `gitops_aws_values` (one flat map
#     whose keys map to the REPLACE_AFTER_APPLY_* placeholders in deploy/gitops
#     and deploy/helm/edap/values-prod.yaml)
# No secret values are exported. Connection strings and passwords are only in
# Secrets Manager and Terraform state.

output "aws_region" {
  description = "Region of the stack."
  value       = var.aws_region
}

output "vpc_id" {
  description = "VPC ID."
  value       = aws_vpc.this.id
}

output "private_subnet_ids" {
  description = "Private subnet IDs (EKS nodes, MSK, RDS, ElastiCache)."
  value       = aws_subnet.private[*].id
}

output "service_cidr" {
  description = "EKS service CIDR (must match NetworkPolicy egress allowed CIDRs in the prod values)."
  value       = local.service_cidr
}

output "vpc_cidr" {
  description = "VPC CIDR (must match NetworkPolicy egress allowed CIDRs in the prod values)."
  value       = var.vpc_cidr
}

output "cluster_name" {
  description = "EKS cluster name."
  value       = aws_eks_cluster.this.name
}

output "cluster_endpoint" {
  description = "EKS API endpoint."
  value       = aws_eks_cluster.this.endpoint
}

output "cluster_certificate_authority_data" {
  description = "Base64 CA data for the EKS API."
  value       = aws_eks_cluster.this.certificate_authority[0].data
}

output "kubeconfig_command" {
  description = "Command to point kubectl at the cluster (requires AWS credentials with EKS access)."
  value       = "aws eks update-kubeconfig --region ${var.aws_region} --name ${aws_eks_cluster.this.name}"
}

output "oidc_provider_arn" {
  description = "IAM OIDC provider ARN used by every IRSA role."
  value       = aws_iam_openid_connect_provider.eks.arn
}

output "node_security_group_id" {
  description = "Security group attached to EKS nodes/pods (allowed into MSK, RDS, Redis)."
  value       = aws_security_group.eks_nodes.id
}

output "msk_cluster_arn" {
  description = "MSK cluster ARN."
  value       = aws_msk_cluster.this.arn
}

output "msk_bootstrap_brokers" {
  description = "MSK plaintext bootstrap brokers (comma-separated, host:9092). This is what the Go services use as KAFKA_BOOTSTRAP."
  value       = aws_msk_cluster.this.bootstrap_brokers
}

output "msk_bootstrap_brokers_tls" {
  description = "MSK TLS bootstrap brokers (host:9094) for future client TLS support."
  value       = aws_msk_cluster.this.bootstrap_brokers_tls
}

output "rds_endpoint" {
  description = "RDS PostgreSQL endpoint (host:port)."
  value       = aws_db_instance.this.endpoint
}

output "rds_address" {
  description = "RDS PostgreSQL hostname."
  value       = aws_db_instance.this.address
}

output "rds_port" {
  description = "RDS PostgreSQL port."
  value       = aws_db_instance.this.port
}

output "rds_database_name" {
  description = "Application database name."
  value       = var.rds_database_name
}

output "rds_identifier" {
  description = "RDS instance identifier (for snapshots/backups)."
  value       = aws_db_instance.this.identifier
}

output "redis_addr" {
  description = "ElastiCache Redis primary endpoint as host:6379. Use as REDIS_ADDR / external.redisAddr."
  value       = "${aws_elasticache_replication_group.redis.primary_endpoint_address}:6379"
}

output "redis_primary_endpoint" {
  description = "ElastiCache Redis primary endpoint hostname."
  value       = aws_elasticache_replication_group.redis.primary_endpoint_address
}

output "ecr_repository_urls" {
  description = "ECR repository URLs keyed by short image name (gateway, aggregator, ..., vllm)."
  value       = { for name, repo in aws_ecr_repository.this : name => repo.repository_url }
}

output "s3_bucket_names" {
  description = "S3 bucket names keyed by purpose (loki, tempo, backups)."
  value       = { for key, bucket in aws_s3_bucket.this : key => bucket.bucket }
}

output "app_secret_name" {
  description = "Secrets Manager secret name synced by External Secrets Operator (edap/<env>/app)."
  value       = aws_secretsmanager_secret.app.name
}

output "app_secret_arn" {
  description = "Secrets Manager secret ARN (read by the ESO IRSA role)."
  value       = aws_secretsmanager_secret.app.arn
}

output "app_secret_keys" {
  description = "Key names stored in the application secret (values are never exported)."
  value       = nonsensitive(keys(local.app_secret_data))
}

output "irsa_role_arns" {
  description = "IRSA role ARNs keyed by purpose (eso, ebs_csi, loki, tempo, backup)."
  value       = { for key, role in aws_iam_role.irsa : key => role.arn }
}

output "eso_role_arn" {
  description = "IRSA role ARN for the External Secrets Operator service account (external-secrets/external-secrets)."
  value       = aws_iam_role.irsa["eso"].arn
}

output "ebs_csi_role_arn" {
  description = "IRSA role ARN attached to the aws-ebs-csi-driver addon."
  value       = aws_iam_role.irsa["ebs_csi"].arn
}

output "loki_role_arn" {
  description = "IRSA role ARN for the optional Loki service account (monitoring/loki)."
  value       = aws_iam_role.irsa["loki"].arn
}

output "tempo_role_arn" {
  description = "IRSA role ARN for the optional Tempo service account (monitoring/tempo)."
  value       = aws_iam_role.irsa["tempo"].arn
}

output "backup_role_arn" {
  description = "IRSA role ARN reserved for a future backup CronJob (edap/edap-backup)."
  value       = aws_iam_role.irsa["backup"].arn
}

output "gitops_aws_values" {
  description = "Flat map consumed by scripts/cloud/render-gitops-aws.ps1 to replace REPLACE_AFTER_APPLY_* placeholders in the GitOps values."
  value = {
    aws_region      = var.aws_region
    environment     = var.environment
    kafka_bootstrap = aws_msk_cluster.this.bootstrap_brokers
    redis_addr      = "${aws_elasticache_replication_group.redis.primary_endpoint_address}:6379"
    vpc_cidr        = var.vpc_cidr
    service_cidr    = local.service_cidr
    app_secret_name = aws_secretsmanager_secret.app.name
    eso_role_arn    = aws_iam_role.irsa["eso"].arn
    loki_role_arn   = aws_iam_role.irsa["loki"].arn
    tempo_role_arn  = aws_iam_role.irsa["tempo"].arn
    loki_bucket     = aws_s3_bucket.this["loki"].bucket
    tempo_bucket    = aws_s3_bucket.this["tempo"].bucket
    backup_bucket   = aws_s3_bucket.this["backups"].bucket
  }
}
