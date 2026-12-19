# Input variables for the EDAP AWS reference stack.
#
# Everything here has a default that is useful for a first `terraform plan`.
# The only values that must be supplied for a real deployment are the admin
# CIDR(s) for the EKS public endpoint and (optionally) the LLM settings that
# are written to Secrets Manager. No secrets have defaults and no secret value
# belongs in a committed tfvars file.

variable "aws_region" {
  description = "AWS region for every resource in this stack."
  type        = string
  default     = "us-east-1"
}

variable "project_name" {
  description = "Short project prefix used in resource names (lowercase, no spaces)."
  type        = string
  default     = "edap"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,14}$", var.project_name))
    error_message = "project_name must be 2-15 lowercase alphanumeric/hyphen characters and start with a letter."
  }
}

variable "environment" {
  description = "Environment name. Also used as the GitOps overlay and Secrets Manager prefix (edap/<environment>/app)."
  type        = string
  default     = "prod"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be one of: dev, staging, prod."
  }
}

# --- Network -----------------------------------------------------------------

variable "vpc_cidr" {
  description = "CIDR for the VPC. Private subnets are /20s carved from this range; pods (VPC CNI) get addresses from these subnets."
  type        = string
  default     = "10.42.0.0/16"

  validation {
    condition     = can(cidrhost(var.vpc_cidr, 0))
    error_message = "vpc_cidr must be a valid IPv4 CIDR block."
  }
}

variable "single_nat_gateway" {
  description = "Use one NAT gateway for all private subnets instead of one per AZ. Saves cost on dev/staging; loses AZ fault isolation for egress. Keep false for production."
  type        = bool
  default     = false
}

variable "enable_vpc_flow_logs" {
  description = "Send VPC flow logs (ALL traffic) to a CloudWatch log group."
  type        = bool
  default     = true
}

variable "log_retention_days" {
  description = "Retention for the CloudWatch log groups created by this stack (EKS control plane, MSK broker logs, VPC flow logs)."
  type        = number
  default     = 30

  validation {
    condition     = contains([1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365, 400, 545, 731, 1096, 1827, 2192, 2557, 2922, 3288, 3653], var.log_retention_days)
    error_message = "log_retention_days must be a retention value accepted by CloudWatch Logs."
  }
}

# --- EKS ---------------------------------------------------------------------

variable "cluster_version" {
  description = "EKS Kubernetes version. Verify it is still a supported version in your region before applying."
  type        = string
  default     = "1.34"
}

variable "eks_deletion_protection" {
  description = "Enable EKS cluster deletion protection. Set false explicitly for disposable dev stacks."
  type        = bool
  default     = true
}

variable "eks_endpoint_public_access" {
  description = "Expose the EKS API endpoint publicly. Keep true for bootstrapping from a workstation; set false for private-only access (requires VPN/bastion or in-VPC automation)."
  type        = bool
  default     = true
}

variable "eks_public_access_cidrs" {
  description = "CIDRs allowed to reach the public EKS API endpoint. Replace 0.0.0.0/0 with your admin egress CIDR(s)."
  type        = list(string)
  default     = ["0.0.0.0/0"]

  validation {
    condition     = alltrue([for c in var.eks_public_access_cidrs : can(cidrhost(c, 0))])
    error_message = "eks_public_access_cidrs must contain valid IPv4 CIDR blocks."
  }
}

variable "node_instance_types" {
  description = "Instance types for the general managed node group."
  type        = list(string)
  default     = ["m6i.large"]
}

variable "node_desired_size" {
  description = "Desired size of the general managed node group."
  type        = number
  default     = 3
}

variable "node_min_size" {
  description = "Minimum size of the general managed node group."
  type        = number
  default     = 2
}

variable "node_max_size" {
  description = "Maximum size of the general managed node group. There is no cluster-autoscaler/Karpenter installed by this stack; raising this only helps if you add one."
  type        = number
  default     = 6
}

variable "node_disk_size_gb" {
  description = "Root EBS volume size (gp3) for each node."
  type        = number
  default     = 50
}

# --- MSK (managed Kafka) -----------------------------------------------------

variable "msk_kafka_version" {
  description = "MSK Kafka version. Must be a version offered by MSK in the region (verify before apply)."
  type        = string
  default     = "3.9.0"
}

variable "msk_instance_type" {
  description = "MSK broker instance type. Three brokers are spread across the three private subnets/AZs."
  type        = string
  default     = "kafka.m5.large"
}

variable "msk_volume_size_gb" {
  description = "EBS storage per MSK broker in GiB."
  type        = number
  default     = 100
}

variable "enable_msk_open_monitoring" {
  description = "Enable MSK Prometheus (JMX + node exporter) open monitoring. Off by default to keep the reference stack cost-neutral; the app-level lag exporter and kafka-exporter still provide consumer metrics."
  type        = bool
  default     = false
}

# --- RDS PostgreSQL ----------------------------------------------------------

variable "rds_engine_version" {
  description = "RDS PostgreSQL major version (major only, so AWS picks the current default minor; auto_minor_version_upgrade is on)."
  type        = string
  default     = "16"
}

variable "rds_instance_class" {
  description = "RDS instance class. Multi-AZ is enabled by default, so this class is provisioned twice."
  type        = string
  default     = "db.r6g.large"
}

variable "rds_allocated_storage_gb" {
  description = "Initial RDS storage in GiB (gp3)."
  type        = number
  default     = 50
}

variable "rds_max_allocated_storage_gb" {
  description = "Maximum RDS autoscaling storage in GiB (0 disables storage autoscaling)."
  type        = number
  default     = 200
}

variable "rds_multi_az" {
  description = "Run RDS in Multi-AZ with a synchronous standby. Recommended for production."
  type        = bool
  default     = true
}

variable "rds_database_name" {
  description = "Application database name inside the RDS instance."
  type        = string
  default     = "edap"

  validation {
    condition     = can(regex("^[a-z][a-z0-9_]{0,62}$", var.rds_database_name))
    error_message = "rds_database_name must be lowercase letters/digits/underscores, starting with a letter."
  }
}

variable "rds_username" {
  description = "Master username for RDS. The password is generated by Terraform and written only to Secrets Manager (never to Git)."
  type        = string
  default     = "edap"

  validation {
    condition     = can(regex("^[a-z][a-z0-9_]{0,62}$", var.rds_username))
    error_message = "rds_username must be lowercase letters/digits/underscores, starting with a letter."
  }
}

variable "rds_backup_retention_days" {
  description = "Automated RDS backup retention in days (0 disables automated backups; not recommended for prod)."
  type        = number
  default     = 7
}

variable "rds_deletion_protection" {
  description = "Enable RDS deletion protection. Set false explicitly for disposable dev stacks."
  type        = bool
  default     = true
}

variable "rds_performance_insights_enabled" {
  description = "Enable RDS Performance Insights (extra cost)."
  type        = bool
  default     = false
}

# --- ElastiCache Redis -------------------------------------------------------

variable "redis_engine_version" {
  description = "ElastiCache Redis engine version. Verify the version and parameter group (default.redis7) are offered in the region."
  type        = string
  default     = "7.1"
}

variable "redis_node_type" {
  description = "ElastiCache node type. Two nodes with automatic failover/Multi-AZ are created by default."
  type        = string
  default     = "cache.t4g.medium"
}

variable "redis_num_cache_clusters" {
  description = "Number of Redis cache nodes. 2 or more enables Multi-AZ + automatic failover."
  type        = number
  default     = 2

  validation {
    condition     = var.redis_num_cache_clusters >= 1 && var.redis_num_cache_clusters <= 6
    error_message = "redis_num_cache_clusters must be between 1 and 6."
  }
}

variable "redis_snapshot_retention_limit" {
  description = "Number of days to retain Redis snapshots (0 disables snapshots)."
  type        = number
  default     = 5
}

# --- ECR ---------------------------------------------------------------------

variable "ecr_repositories" {
  description = "ECR repository names (created as <project_name>/<name>). The release workflow pushes to GHCR; ECR is the optional AWS mirror/backup path."
  type        = list(string)
  default     = ["gateway", "aggregator", "lag-exporter", "tool-service", "executor", "fault-http", "python", "vllm"]
}

variable "ecr_force_delete" {
  description = "Allow `terraform destroy` to delete non-empty ECR repositories."
  type        = bool
  default     = false
}

# --- Secrets Manager / application secret ------------------------------------

variable "secret_recovery_window_days" {
  description = "Recovery window when the application secret is deleted (0 = immediate deletion)."
  type        = number
  default     = 7
}

variable "llm_base_url" {
  description = "OpenAI-compatible LLM base URL written to the app secret as LLM_BASE_URL (for example an external gateway or an in-cluster vLLM service). Leave empty to omit the key and manage it in Secrets Manager directly."
  type        = string
  default     = ""
}

variable "llm_model" {
  description = "LLM model name written to the app secret as LLM_MODEL. Leave empty to omit the key."
  type        = string
  default     = ""
}

variable "llm_api_key" {
  description = "LLM API key written to the app secret as LLM_API_KEY. Prefer TF_VAR_llm_api_key or a gitignored tfvars file; never commit it."
  type        = string
  sensitive   = true
  default     = ""
}

variable "extra_app_secret_values" {
  description = "Additional key/value pairs merged into the edap/<environment>/app Secrets Manager JSON (for example GRAFANA_ADMIN_PASSWORD or LLM_TEMPERATURE). Values are sensitive and end up in Terraform state; use an encrypted remote backend."
  type        = map(string)
  sensitive   = true
  default     = {}
}
