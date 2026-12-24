variable "region" {
  description = "AWS region."
  type        = string
  default     = "us-east-1"
}

variable "name" {
  description = "Prefix for every resource."
  type        = string
  default     = "turnpike"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,20}$", var.name))
    error_message = "Use 2 to 21 lowercase letters, digits and dashes, starting with a letter."
  }
}

variable "vpc_cidr" {
  description = "Address range of the VPC. It is split into two public and two private subnets."
  type        = string
  default     = "10.40.0.0/16"
}

variable "kubernetes_version" {
  description = "EKS version. Keep it in standard support, because extended support costs six times as much."
  type        = string
  default     = "1.36"
}

variable "admin_principal_arn" {
  description = "IAM role or user that gets cluster admin access."
  type        = string
}

variable "api_allowed_cidrs" {
  description = "Addresses that may reach the Kubernetes API."
  type        = list(string)

  validation {
    condition     = length(var.api_allowed_cidrs) > 0 && !contains(var.api_allowed_cidrs, "0.0.0.0/0")
    error_message = "List at least one range, and do not open the Kubernetes API to the internet."
  }
}

variable "node_instance_type" {
  description = "Worker instance type. The published image is built for amd64."
  type        = string
  default     = "t3a.medium"
}

variable "node_count" {
  description = "Worker count: normal, and the most the group may grow to."
  type = object({
    desired = number
    max     = number
  })
  default = { desired = 2, max = 5 }

  validation {
    condition     = var.node_count.desired >= 2 && var.node_count.max > var.node_count.desired
    error_message = "Use at least two nodes, and leave room to add one during upgrades."
  }
}

variable "cache_node_type" {
  description = "ElastiCache node type."
  type        = string
  default     = "cache.t4g.small"
}

variable "cache_token_version" {
  description = "Increase to replace the Valkey password."
  type        = number
  default     = 1
}

variable "provider_key_names" {
  description = "Provider API keys to make room for. Terraform creates empty secrets. You set the values."
  type        = set(string)
  default     = ["OPENAI_API_KEY"]
}
