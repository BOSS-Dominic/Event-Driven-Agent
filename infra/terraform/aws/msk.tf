# Amazon MSK (provisioned) replacing the Compose Kafka broker.
#
# Design notes / known gaps (see docs/cloud.md and README.md):
#   * Three brokers, one in each private subnet/AZ.
#   * Client traffic stays inside the VPC and is restricted by security groups
#     to the EKS node security group. Brokers are never publicly reachable.
#   * The Go services use segmentio/kafka-go with plaintext ports only: no
#     SASL/TLS configuration is exposed. We therefore enable the
#     TLS_PLAINTEXT client listener and leave unauthenticated access on. The
#     app connects on 9092; 9094 (TLS) is ready for the day the Go code gains
#     TLS/SASL support. MSK Serverless (IAM-only) is NOT compatible until then.
#   * MSK open monitoring (JMX/node exporter) is optional; the kafka-exporter
#     in Compose is local-only and replaced by MSK open monitoring and/or the
#     app's own lag-exporter in the cloud path.

resource "aws_cloudwatch_log_group" "msk" {
  name              = "/aws/msk/${local.name}"
  retention_in_days = var.log_retention_days
  tags              = local.tags
}

resource "aws_security_group" "msk" {
  name        = "${local.name}-msk"
  description = "EDAP ${var.environment} MSK brokers: Kafka ports from EKS nodes only"
  vpc_id      = aws_vpc.this.id

  tags = merge(local.tags, { Name = "${local.name}-msk" })
}

resource "aws_vpc_security_group_ingress_rule" "msk_self" {
  security_group_id            = aws_security_group.msk.id
  description                  = "Broker-to-broker traffic (in-cluster encryption)"
  ip_protocol                  = "-1"
  referenced_security_group_id = aws_security_group.msk.id
}

# 9092 plaintext: the listener the current Go services speak.
resource "aws_vpc_security_group_ingress_rule" "msk_from_nodes_plaintext" {
  security_group_id            = aws_security_group.msk.id
  description                  = "Kafka plaintext (9092) from EKS nodes/pods"
  from_port                    = 9092
  to_port                      = 9092
  ip_protocol                  = "tcp"
  referenced_security_group_id = aws_security_group.eks_nodes.id
}

# 9094 TLS: reserved for when the clients support TLS. Harmless while unused.
resource "aws_vpc_security_group_ingress_rule" "msk_from_nodes_tls" {
  security_group_id            = aws_security_group.msk.id
  description                  = "Kafka TLS (9094) from EKS nodes/pods (future client TLS)"
  from_port                    = 9094
  to_port                      = 9094
  ip_protocol                  = "tcp"
  referenced_security_group_id = aws_security_group.eks_nodes.id
}

# 9098 IAM: reserved for a future IAM/SASL client or MSK Serverless migration.
resource "aws_vpc_security_group_ingress_rule" "msk_from_nodes_iam" {
  security_group_id            = aws_security_group.msk.id
  description                  = "Kafka IAM/SASL (9098) from EKS nodes/pods (future IAM auth)"
  from_port                    = 9098
  to_port                      = 9098
  ip_protocol                  = "tcp"
  referenced_security_group_id = aws_security_group.eks_nodes.id
}

resource "aws_vpc_security_group_egress_rule" "msk_all" {
  security_group_id = aws_security_group.msk.id
  description       = "MSK brokers to AWS control plane and VPC"
  ip_protocol       = "-1"
  cidr_ipv4         = "0.0.0.0/0"
}

resource "aws_msk_cluster" "this" {
  cluster_name           = "${local.name}-kafka"
  kafka_version          = var.msk_kafka_version
  number_of_broker_nodes = 3

  broker_node_group_info {
    instance_type   = var.msk_instance_type
    client_subnets  = aws_subnet.private[*].id
    security_groups = [aws_security_group.msk.id]

    storage_info {
      ebs_storage_info {
        volume_size = var.msk_volume_size_gb
      }
    }
  }

  # Client broker TLS + plaintext listener; broker-to-broker traffic encrypted.
  # Unauthenticated access is left enabled because the Go clients only speak
  # plaintext; see the header note.
  encryption_info {
    encryption_in_transit {
      client_broker = "TLS_PLAINTEXT"
      in_cluster    = true
    }
  }

  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = true
        log_group = aws_cloudwatch_log_group.msk.name
      }
    }
  }

  dynamic "open_monitoring" {
    for_each = var.enable_msk_open_monitoring ? [1] : []
    content {
      prometheus {
        jmx_exporter {
          enabled_in_broker = true
        }
        node_exporter {
          enabled_in_broker = true
        }
      }
    }
  }

  tags = merge(local.tags, { Name = "${local.name}-kafka" })

  depends_on = [
    aws_cloudwatch_log_group.msk,
    aws_vpc_security_group_ingress_rule.msk_self,
    aws_vpc_security_group_ingress_rule.msk_from_nodes_plaintext,
    aws_vpc_security_group_ingress_rule.msk_from_nodes_tls,
    aws_vpc_security_group_ingress_rule.msk_from_nodes_iam,
    aws_vpc_security_group_egress_rule.msk_all,
  ]

  timeouts {
    create = "90m"
    update = "90m"
    delete = "90m"
  }
}
