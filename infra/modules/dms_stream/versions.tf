terraform {
  required_version = ">= 1.11"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 6.28.0"
    }
    archive = {
      source  = "hashicorp/archive"
      version = ">= 2.7.0"
    }
    # awscc_kinesis_channel (streaming tables) has no hashicorp/aws resource yet.
    awscc = {
      source  = "hashicorp/awscc"
      version = ">= 1.112.0"
    }
  }
}
