resource "aws_secretsmanager_secret" "redis_url" {
  name                    = "${var.name}/TURNPIKE_REDIS_URL"
  recovery_window_in_days = 7
}

resource "aws_secretsmanager_secret_version" "redis_url" {
  secret_id = aws_secretsmanager_secret.redis_url.id
  secret_string_wo = join("", [
    "rediss://:", ephemeral.random_password.cache.result,
    "@", aws_elasticache_replication_group.this.primary_endpoint_address, ":6379/0",
  ])
  secret_string_wo_version = var.cache_token_version
}

resource "aws_secretsmanager_secret" "provider_key" {
  for_each                = var.provider_key_names
  name                    = "${var.name}/${each.key}"
  recovery_window_in_days = 7
}

# The External Secrets Operator reads these secrets, and nothing else, through Pod Identity.
resource "aws_iam_role" "secrets_reader" {
  name = "${var.name}-secrets-reader"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = ["sts:AssumeRole", "sts:TagSession"]
      Principal = { Service = "pods.eks.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "secrets_reader" {
  name = "read-turnpike-secrets"
  role = aws_iam_role.secrets_reader.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
      Resource = concat(
        [aws_secretsmanager_secret.redis_url.arn],
        [for secret in aws_secretsmanager_secret.provider_key : secret.arn],
      )
    }]
  })
}

resource "aws_eks_pod_identity_association" "secrets_reader" {
  cluster_name    = aws_eks_cluster.this.name
  namespace       = "external-secrets"
  service_account = "external-secrets"
  role_arn        = aws_iam_role.secrets_reader.arn
}
