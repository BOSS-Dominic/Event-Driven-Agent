# ElastiCache Redis replacing the Compose redis service (aggregator
# idempotency + aggregation-window store).
#
# Security posture:
#   * private subnets only, security group open on 6379 only to EKS nodes;
#   * at-rest encryption enabled;
#   * in-transit encryption and AUTH tokens are intentionally OFF because the
#     aggregator builds go-redis with `Options{Addr: host:port}` and has no
#     password/TLS configuration (internal/store/redis.go). Enabling either
#     would break the aggregator. See docs/cloud.md "Gaps" and the upgrade path.
#   * Multi-AZ with automatic failover when redis_num_cache_clusters >= 2.

resource "aws_elasticache_subnet_group" "redis" {
  name       = "${local.name}-redis"
  subnet_ids = aws_subnet.private[*].id

  tags = merge(local.tags, { Name = "${local.name}-redis" })
}

resource "aws_security_group" "redis" {
  name        = "${local.name}-redis"
  description = "EDAP ${var.environment} ElastiCache Redis: 6379 from EKS nodes only"
  vpc_id      = aws_vpc.this.id

  tags = merge(local.tags, { Name = "${local.name}-redis" })
}

resource "aws_vpc_security_group_ingress_rule" "redis_from_nodes" {
  security_group_id            = aws_security_group.redis.id
  description                  = "Redis (6379) from EKS nodes/pods"
  from_port                    = 6379
  to_port                      = 6379
  ip_protocol                  = "tcp"
  referenced_security_group_id = aws_security_group.eks_nodes.id
}

resource "aws_vpc_security_group_egress_rule" "redis_all" {
  security_group_id = aws_security_group.redis.id
  description       = "Redis to AWS control plane and VPC"
  ip_protocol       = "-1"
  cidr_ipv4         = "0.0.0.0/0"
}

resource "aws_elasticache_replication_group" "redis" {
  replication_group_id = "${local.name}-redis"
  description          = "EDAP ${var.environment} Redis store for aggregator idempotency and window keys"

  engine         = "redis"
  engine_version = var.redis_engine_version
  node_type      = var.redis_node_type
  port           = 6379

  num_cache_clusters = var.redis_num_cache_clusters
  subnet_group_name  = aws_elasticache_subnet_group.redis.name
  security_group_ids = [aws_security_group.redis.id]

  # Matches the default.redis<N> family to the configured engine major.
  parameter_group_name = "default.redis${split(".", var.redis_engine_version)[0]}"

  automatic_failover_enabled = var.redis_num_cache_clusters > 1
  multi_az_enabled           = var.redis_num_cache_clusters > 1

  at_rest_encryption_enabled = true
  # See the header: the aggregator cannot present an AUTH token or speak TLS.
  transit_encryption_enabled = false

  snapshot_retention_limit   = var.redis_snapshot_retention_limit
  snapshot_window            = "03:00-04:00"
  maintenance_window         = "sun:05:00-sun:06:00"
  auto_minor_version_upgrade = true
  apply_immediately          = false
  final_snapshot_identifier  = "${local.name}-redis-final"

  tags = merge(local.tags, { Name = "${local.name}-redis" })

  depends_on = [
    aws_elasticache_subnet_group.redis,
    aws_vpc_security_group_ingress_rule.redis_from_nodes,
    aws_vpc_security_group_egress_rule.redis_all,
  ]
}
