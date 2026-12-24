resource "aws_security_group" "cache" {
  name_prefix = "${var.name}-cache-"
  description = "Valkey, reachable from the cluster only"
  vpc_id      = aws_vpc.this.id

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_vpc_security_group_ingress_rule" "cache" {
  security_group_id            = aws_security_group.cache.id
  referenced_security_group_id = aws_eks_cluster.this.vpc_config[0].cluster_security_group_id
  ip_protocol                  = "tcp"
  from_port                    = 6379
  to_port                      = 6379
  description                  = "From EKS nodes and pods"
}

resource "aws_elasticache_subnet_group" "this" {
  name       = var.name
  subnet_ids = aws_subnet.private[*].id
}

resource "aws_elasticache_parameter_group" "this" {
  name   = var.name
  family = "valkey8"

  # Under memory pressure only keys with an expiry may go: cached replies have one, ledgers do not.
  parameter {
    name  = "maxmemory-policy"
    value = "volatile-lru"
  }
}

ephemeral "random_password" "cache" {
  length  = 48
  special = false
}

resource "aws_elasticache_replication_group" "this" {
  replication_group_id = var.name
  description          = "Limits, budgets and cached replies"
  engine               = "valkey"
  engine_version       = "8.1"
  node_type            = var.cache_node_type
  parameter_group_name = aws_elasticache_parameter_group.this.name
  subnet_group_name    = aws_elasticache_subnet_group.this.name
  security_group_ids   = [aws_security_group.cache.id]

  num_cache_clusters         = 2
  automatic_failover_enabled = true
  multi_az_enabled           = true

  at_rest_encryption_enabled = true
  transit_encryption_enabled = true
  auth_token_wo              = ephemeral.random_password.cache.result
  auth_token_wo_version      = var.cache_token_version
  auth_token_update_strategy = "SET"

  # Budgets live here, so keep a week of daily copies.
  snapshot_retention_limit = 7
}
