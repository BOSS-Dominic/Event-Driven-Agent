# Account/region discovery and the OIDC certificate used for the IAM OIDC
# provider thumbprint (AWS no longer requires a thumbprint for EKS-issued OIDC
# providers, but setting the current one keeps older provider/AWS combinations
# happy and is harmless).

data "aws_caller_identity" "current" {}

data "aws_partition" "current" {}

data "aws_region" "current" {}

data "aws_availability_zones" "available" {
  state = "available"

  filter {
    name   = "opt-in-status"
    values = ["opt-in-not-required"]
  }
}

data "tls_certificate" "oidc" {
  url = aws_eks_cluster.this.identity[0].oidc[0].issuer
}
