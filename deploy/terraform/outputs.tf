output "cluster_name" {
  description = "For aws eks update-kubeconfig."
  value       = aws_eks_cluster.this.name
}

output "image_repository" {
  description = "Push the image here, and set image.repository to it."
  value       = aws_ecr_repository.this.repository_url
}

output "secret_names" {
  description = "For secrets.external.data in the Helm values."
  value = merge(
    { TURNPIKE_REDIS_URL = aws_secretsmanager_secret.redis_url.name },
    { for name, secret in aws_secretsmanager_secret.provider_key : name => secret.name },
  )
}
