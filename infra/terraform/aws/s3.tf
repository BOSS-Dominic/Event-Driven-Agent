# S3 buckets for Loki (logs), Tempo (traces) and backups.
#
# Baseline on every bucket: Block Public Access (all four), BucketOwnerEnforced
# ownership, versioning, SSE-S3 (AES256) default encryption, TLS-only bucket
# policy, and a lifecycle that aborts incomplete uploads and bounds retention.
# The buckets are private; only the matching IRSA roles (iam.tf) have access.
# Note: the chart/Compose stack does not deploy Loki, Tempo or a DB backup job
# to AWS yet -- see docs/cloud.md "Gaps"; the buckets and roles are provisioned
# so those optional workloads can be enabled without another Terraform change.

resource "aws_s3_bucket" "this" {
  for_each = local.s3_buckets

  bucket = "${local.name}-${data.aws_caller_identity.current.account_id}-${each.key}"

  tags = merge(local.tags, {
    Name    = "${local.name}-${each.key}"
    Purpose = each.value.purpose
  })
}

resource "aws_s3_bucket_public_access_block" "this" {
  for_each = aws_s3_bucket.this

  bucket = each.value.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "this" {
  for_each = aws_s3_bucket.this

  bucket = each.value.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_versioning" "this" {
  for_each = aws_s3_bucket.this

  bucket = each.value.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "this" {
  for_each = aws_s3_bucket.this

  bucket = each.value.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

data "aws_iam_policy_document" "s3_tls_only" {
  for_each = aws_s3_bucket.this

  statement {
    sid    = "DenyInsecureTransport"
    effect = "Deny"

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    actions = ["s3:*"]
    resources = [
      each.value.arn,
      "${each.value.arn}/*",
    ]

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_s3_bucket_policy" "this" {
  for_each = aws_s3_bucket.this

  bucket = each.value.id
  policy = data.aws_iam_policy_document.s3_tls_only[each.key].json

  depends_on = [aws_s3_bucket_public_access_block.this]
}

resource "aws_s3_bucket_lifecycle_configuration" "this" {
  for_each = aws_s3_bucket.this

  bucket = each.value.id

  rule {
    id     = "abort-incomplete-multipart"
    status = "Enabled"

    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }

  rule {
    id     = "expire-current-and-noncurrent"
    status = "Enabled"

    filter {}

    # Backups move to Instant Retrieval after 30 days before expiring at 365.
    dynamic "transition" {
      for_each = local.s3_buckets[each.key].transition_days == null ? [] : [local.s3_buckets[each.key].transition_days]
      content {
        days          = transition.value
        storage_class = "GLACIER_IR"
      }
    }

    expiration {
      days = local.s3_buckets[each.key].expiration_days
    }

    noncurrent_version_expiration {
      noncurrent_days = 7
    }
  }

  depends_on = [aws_s3_bucket_versioning.this]
}
