plugin "terraform" {
  enabled = true
  preset  = "all"
}

plugin "aws" {
  enabled = true
  version = "0.50.0"
  source  = "github.com/terraform-linters/tflint-ruleset-aws"
}

# Files are split by subject, so there is no main.tf.
rule "terraform_standard_module_structure" {
  enabled = false
}
