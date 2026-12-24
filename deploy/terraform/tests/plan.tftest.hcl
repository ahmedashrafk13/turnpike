# Runs against a mocked AWS provider: no account, no credentials and no cost. The random provider
# is real, because it needs none. The tests check what this configuration asks for. They cannot
# show that AWS would accept it.

mock_provider "aws" {
  mock_data "aws_availability_zones" {
    defaults = { names = ["us-east-1a", "us-east-1b", "us-east-1c"] }
  }
  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::123456789012:role/mock" }
  }
  mock_resource "aws_secretsmanager_secret" {
    defaults = { arn = "arn:aws:secretsmanager:us-east-1:123456789012:secret:mock" }
  }
  mock_resource "aws_launch_template" {
    defaults = { id = "lt-0123456789abcdef0", latest_version = 1 }
  }
}

variables {
  admin_principal_arn = "arn:aws:iam::123456789012:role/admin"
  api_allowed_cidrs   = ["203.0.113.0/24"]
}

run "network_is_private" {
  command = apply

  assert {
    condition     = length(distinct(concat(aws_subnet.public[*].cidr_block, aws_subnet.private[*].cidr_block))) == 4
    error_message = "Subnets overlap."
  }
  assert {
    condition     = toset(aws_eks_node_group.this.subnet_ids) == toset(aws_subnet.private[*].id)
    error_message = "Nodes must be in private subnets."
  }
  assert {
    condition     = !contains(aws_eks_cluster.this.vpc_config[0].public_access_cidrs, "0.0.0.0/0")
    error_message = "The Kubernetes API is open to the internet."
  }
  assert {
    condition     = aws_vpc_security_group_ingress_rule.cache.cidr_ipv4 == null
    error_message = "Valkey must be reachable by security group only."
  }
}

run "ledger_store_is_durable_and_encrypted" {
  command = apply

  assert {
    condition = alltrue([
      aws_elasticache_replication_group.this.transit_encryption_enabled,
      aws_elasticache_replication_group.this.at_rest_encryption_enabled,
      aws_elasticache_replication_group.this.automatic_failover_enabled,
      aws_elasticache_replication_group.this.multi_az_enabled,
    ])
    error_message = "Valkey needs encryption and a replica in another zone."
  }
  assert {
    condition     = one(aws_elasticache_parameter_group.this.parameter).value == "volatile-lru"
    error_message = "This eviction policy could delete budgets."
  }
}

run "network_policies_are_enforced" {
  command = apply

  assert {
    condition     = jsondecode(aws_eks_addon.network.configuration_values).enableNetworkPolicy == "true"
    error_message = "NetworkPolicy objects would have no effect."
  }
}

run "secrets_role_reads_only_our_secrets" {
  command = apply

  variables {
    provider_key_names = ["OPENAI_API_KEY", "AZURE_OPENAI_API_KEY"]
  }

  assert {
    condition     = length(jsondecode(aws_iam_role_policy.secrets_reader.policy).Statement[0].Resource) == 3
    error_message = "Expected the Redis URL and two provider keys."
  }
  assert {
    condition     = !strcontains(aws_iam_role_policy.secrets_reader.policy, "\"*\"")
    error_message = "The role must not read every secret."
  }
  assert {
    condition     = output.secret_names["AZURE_OPENAI_API_KEY"] == "turnpike/AZURE_OPENAI_API_KEY"
    error_message = "Secret names changed. The Helm values depend on them."
  }
}

run "refuses_an_open_kubernetes_api" {
  command = plan

  variables {
    api_allowed_cidrs = ["0.0.0.0/0"]
  }

  expect_failures = [var.api_allowed_cidrs]
}

run "refuses_a_single_node" {
  command = plan

  variables {
    node_count = { desired = 1, max = 3 }
  }

  expect_failures = [var.node_count]
}
