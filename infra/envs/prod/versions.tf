terraform {
  # Ephemeral resources and write-only arguments keep the DMS password out of state.
  required_version = ">= 1.11"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 6.28.0"
    }
    random = {
      source  = "hashicorp/random"
      version = ">= 3.7.0"
    }
    archive = {
      source  = "hashicorp/archive"
      version = ">= 2.7.0"
    }
    awscc = {
      source  = "hashicorp/awscc"
      version = ">= 1.112.0"
    }
  }

  backend "s3" {
    bucket       = "gabriel-jacobina-terraform-state"
    key          = "cdc-iceberg-bench/prod/terraform.tfstate"
    region       = "us-east-1"
    use_lockfile = true
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project   = "cdc-bench"
      Repo      = "cdc-iceberg-bench"
      Env       = "prod"
      terraform = "true"
    }
  }
}

# Only for the Kinesis streaming table, which hashicorp/aws doesn't support yet.
# awscc has no default tags: the resource sets its own.
provider "awscc" {
  region = var.aws_region
}
