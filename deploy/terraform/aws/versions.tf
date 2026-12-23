terraform {
  required_version = "~> 1.17"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "6.75.0"
    }
  }
}

# The region and the credentials profile come from scripts/cloud-env.sh, which the leftover check
# reads too: it must look where the server was made.
provider "aws" {
  default_tags {
    tags = local.tags
  }
}
