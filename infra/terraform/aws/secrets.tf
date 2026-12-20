# Secrets Manager application secret.
#
# One JSON secret, `edap/<environment>/app`, is the single source of truth for
# runtime credentials and integration settings that must not live in Git:
#
#   POSTGRES_DSN              postgres://user:pass@rds:5432/edap?sslmode=require
#   TOOL_API_KEY              random shared key between tool-service and Python
#   GRAFANA_ADMIN_PASSWORD    random Grafana admin password (monitoring ns)
#   executorApiToken          random bearer token for the executor approval API/UI
#                             (chart key `executorApiToken` -> EXECUTOR_API_TOKEN,
#                             secretKeyRef made non-optional by the prod overlay)
#   LLM_BASE_URL / LLM_MODEL  only when supplied via variables
#   LLM_API_KEY               only when supplied via variables
#   <extra keys>              var.extra_app_secret_values, e.g.
#                             executorNotifyWebhookUrl for the optional Slack-
#                             compatible webhook (absent key = notifications off)
#
# External Secrets Operator (IRSA role `eso`, see iam.tf) extracts every key
# into the `edap-secrets` Kubernetes Secret in the edap namespace; a second
# ExternalSecret in the monitoring namespace projects GRAFANA_ADMIN_PASSWORD
# into the `grafana-admin` Secret used by kube-prometheus-stack.
#
# The generated values are stored in Terraform state. Use an encrypted remote
# backend with restricted access (see README) and never commit tfstate/tfvars.

resource "random_password" "rds" {
  length  = 32
  special = false
  # Avoid ambiguous characters that make copy/paste debugging painful.
  upper   = true
  lower   = true
  numeric = true
}

resource "random_password" "tool_api_key" {
  length  = 40
  special = false
}

resource "random_password" "grafana_admin" {
  length  = 32
  special = false
}

# Bearer token for the executor's approval API (/actions, /audit, POST
# approve/reject) and the embedded /ui console. Kept separate from TOOL_API_KEY
# so the two trust boundaries can be rotated independently.
resource "random_password" "executor_api_token" {
  length  = 40
  special = false
}

locals {
  # Kept in one place so the DSN format can be reviewed. `urlencode` protects
  # the username/password if a password ever contains reserved characters.
  rds_dsn = "postgres://${urlencode(var.rds_username)}:${urlencode(random_password.rds.result)}@${aws_db_instance.this.address}:${aws_db_instance.this.port}/${var.rds_database_name}?sslmode=require"

  app_secret_data = merge(
    {
      POSTGRES_DSN           = local.rds_dsn
      TOOL_API_KEY           = random_password.tool_api_key.result
      GRAFANA_ADMIN_PASSWORD = random_password.grafana_admin.result
      executorApiToken       = random_password.executor_api_token.result
    },
    var.llm_base_url != "" ? { LLM_BASE_URL = var.llm_base_url } : {},
    var.llm_model != "" ? { LLM_MODEL = var.llm_model } : {},
    var.llm_api_key != "" ? { LLM_API_KEY = var.llm_api_key } : {},
    var.extra_app_secret_values,
  )
}

resource "aws_secretsmanager_secret" "app" {
  name                    = local.app_secret_name
  description             = "EDAP ${var.environment} runtime secrets and integration settings (synced by External Secrets Operator into edap-secrets)"
  recovery_window_in_days = var.secret_recovery_window_days

  tags = merge(local.tags, { Name = local.app_secret_name })
}

resource "aws_secretsmanager_secret_version" "app" {
  secret_id     = aws_secretsmanager_secret.app.id
  secret_string = jsonencode(local.app_secret_data)

  depends_on = [aws_db_instance.this]
}
