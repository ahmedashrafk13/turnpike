# Running on AWS

**This Terraform has never been applied to a real account.** CI formats, validates and lints it, and runs `terraform test` against a mocked AWS provider. That shows the configuration is consistent and asks for what it should. It does not show that AWS accepts it, that the add-ons start, or that the load balancer settings behave as described. Treat the first `apply` as a test.

## What it creates

- A VPC with two public and two private subnets in two zones, and one NAT gateway.
- An EKS cluster with a managed node group in the private subnets. Network policy enforcement is switched on, since EKS ignores such policies by default.
- ElastiCache for Valkey, one primary and one replica in another zone, with TLS, a password and daily snapshots.
- Secrets Manager entries. The Redis URL is filled in with write-only arguments, so the password never enters the Terraform state. Provider keys are created empty, and you set them yourself.
- A role that lets the External Secrets Operator read those secrets and no others.
- An ECR repository with immutable tags.

## EKS or ECS

ECS on Fargate would be cheaper and simpler for one service: no control plane fee and no nodes to patch. Three tasks of 0.5 vCPU and 1 GB cost about $54 a month, against $131 for the control plane and nodes here.

EKS was chosen because the behaviour that matters most, draining long streams on a rollout, is tested in CI on a real Kubernetes cluster with the same chart. An ECS deployment would need its own untested version of that. If you have no other Kubernetes workload, ECS is the better choice, and Fargate's limit of 120 seconds between stop signal and kill becomes the longest stream you can drain.

## Approximate cost

List prices for us-east-1, December 2026, 730 hours, before traffic, logs and tax:

| Item | Monthly |
|---|---|
| EKS control plane, $0.10/h | $73 |
| 2 x t3a.medium, $0.0376/h | $55 |
| 2 x 20 GB gp3 | $3 |
| NAT gateway, $0.045/h, and its IPv4 address | $37 |
| Internal load balancer, $0.0225/h | $16 |
| 2 x cache.t4g.small Valkey, $0.0256/h | $37 |
| 2 secrets | $1 |
| **Total** | **about $222** |

The NAT gateway adds $0.045 per GB. Three gateway pods fit on two nodes. The autoscaler's maximum of twelve needs more.

## Steps

```bash
cd deploy/terraform
terraform init
terraform apply -var admin_principal_arn=ARN -var 'api_allowed_cidrs=["YOUR_IP/32"]'
```

The state is local unless you add a backend. Then:

1. Set each provider key: `aws secretsmanager put-secret-value --secret-id turnpike/OPENAI_API_KEY --secret-string ...`
2. Build the image for amd64 and push it to the `image_repository` output.
3. Install the [External Secrets Operator](https://external-secrets.io) in the namespace `external-secrets`, and create a `ClusterSecretStore` named `aws` for Secrets Manager in your region. The role is already bound to its service account.
4. Install the [AWS Load Balancer Controller](https://kubernetes-sigs.github.io/aws-load-balancer-controller/). Its IAM role is **not** part of this Terraform. Follow its installation guide.
5. Put your account, region and host name in `deploy/aws/values.yaml`, then run `helm install turnpike deploy/helm/turnpike -f deploy/aws/values.yaml`.

## Load balancer settings that matter for streams

- `deregistration_delay` must be longer than the longest stream, or the load balancer cuts streams that the pod is still finishing.
- `idle_timeout` counts silence, not total time. It must be longer than the provider's idle timeout.
- `lameDuckSeconds` is 20 and not 5, because a load balancer takes longer than kube-proxy to stop sending requests.

These values come from the documentation. The kind test uses kube-proxy only.
