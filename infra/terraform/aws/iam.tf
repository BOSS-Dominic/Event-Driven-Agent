# EKS OIDC provider, IRSA roles and least-privilege policies.
#
# Each role is assumed only by one Kubernetes ServiceAccount through the
# cluster's OIDC provider. The `sub` condition pins namespace + service
# account; the `aud` condition pins sts.amazonaws.com.

resource "aws_iam_openid_connect_provider" "eks" {
  url             = aws_eks_cluster.this.identity[0].oidc[0].issuer
  client_id_list  = ["sts.amazonaws.com"]
  thumbprint_list = [data.tls_certificate.oidc.certificates[0].sha1_fingerprint]

  tags = local.tags
}

data "aws_iam_policy_document" "irsa_assume" {
  for_each = local.irsa_roles

  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.eks.arn]
    }

    condition {
      test     = "StringEquals"
      variable = "${local.oidc_host}:aud"
      values   = ["sts.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "${local.oidc_host}:sub"
      values   = ["system:serviceaccount:${each.value.namespace}:${each.value.service_account}"]
    }
  }
}

resource "aws_iam_role" "irsa" {
  for_each = local.irsa_roles

  name                 = "${local.name}-${replace(each.key, "_", "-")}"
  description          = each.value.description
  assume_role_policy   = data.aws_iam_policy_document.irsa_assume[each.key].json
  max_session_duration = 3600
  tags                 = merge(local.tags, { Name = "${local.name}-${each.key}" })
}

# --- EBS CSI driver ----------------------------------------------------------
# Attached to the controller ServiceAccount by the aws-ebs-csi-driver addon
# (`service_account_role_arn` in eks.tf). This is what makes gp3
# PersistentVolumes work for Prometheus/Loki/Tempo.

resource "aws_iam_role_policy_attachment" "ebs_csi" {
  role       = aws_iam_role.irsa["ebs_csi"].name
  policy_arn = "arn:${data.aws_partition.current.partition}:iam::aws:policy/service-role/AmazonEBSCSIDriverPolicy"
}

# --- External Secrets Operator ----------------------------------------------
# Read-only on exactly the application secret. The ESO controller syncs it into
# the `edap-secrets` Kubernetes Secret (see deploy/helm/edap/templates/externalsecret.yaml).

data "aws_iam_policy_document" "eso" {
  statement {
    sid    = "ReadEdapAppSecret"
    effect = "Allow"
    actions = [
      "secretsmanager:GetSecretValue",
      "secretsmanager:DescribeSecret",
    ]
    resources = [aws_secretsmanager_secret.app.arn]
  }
}

resource "aws_iam_role_policy" "eso" {
  name   = "${local.name}-eso-secrets"
  role   = aws_iam_role.irsa["eso"].id
  policy = data.aws_iam_policy_document.eso.json
}

# --- Loki (S3 log chunks) ----------------------------------------------------

data "aws_iam_policy_document" "loki_s3" {
  statement {
    sid       = "ListLokiBucket"
    effect    = "Allow"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.this["loki"].arn]
  }

  statement {
    sid       = "ReadWriteLokiObjects"
    effect    = "Allow"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
    resources = ["${aws_s3_bucket.this["loki"].arn}/*"]
  }
}

resource "aws_iam_role_policy" "loki" {
  name   = "${local.name}-loki-s3"
  role   = aws_iam_role.irsa["loki"].id
  policy = data.aws_iam_policy_document.loki_s3.json
}

# --- Tempo (S3 trace blocks) -------------------------------------------------

data "aws_iam_policy_document" "tempo_s3" {
  statement {
    sid       = "ListTempoBucket"
    effect    = "Allow"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.this["tempo"].arn]
  }

  statement {
    sid       = "ReadWriteTempoObjects"
    effect    = "Allow"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
    resources = ["${aws_s3_bucket.this["tempo"].arn}/*"]
  }
}

resource "aws_iam_role_policy" "tempo" {
  name   = "${local.name}-tempo-s3"
  role   = aws_iam_role.irsa["tempo"].id
  policy = data.aws_iam_policy_document.tempo_s3.json
}

# --- Backups (reserved) ------------------------------------------------------

data "aws_iam_policy_document" "backup_s3" {
  statement {
    sid       = "ListBackupBucket"
    effect    = "Allow"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.this["backups"].arn]
  }

  statement {
    sid       = "ReadWriteBackupObjects"
    effect    = "Allow"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
    resources = ["${aws_s3_bucket.this["backups"].arn}/*"]
  }
}

resource "aws_iam_role_policy" "backup" {
  name   = "${local.name}-backup-s3"
  role   = aws_iam_role.irsa["backup"].id
  policy = data.aws_iam_policy_document.backup_s3.json
}
