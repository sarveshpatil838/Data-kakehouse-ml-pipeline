terraform {
  required_version = ">= 1.6.0"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.0" }
  }
  backend "s3" {
    bucket = "my-terraform-state"
    key    = "data-lakehouse/dev/terraform.tfstate"
    region = "us-east-1"
  }
}

provider "aws" {
  region = var.aws_region
  default_tags { tags = { Environment = "dev", Project = "data-lakehouse", ManagedBy = "terraform" } }
}

module "vpc" {
  source      = "../../modules/vpc"
  env         = var.env
  cidr_block  = "10.0.0.0/16"
}

module "s3" {
  source      = "../../modules/s3"
  env         = var.env
  bucket_name = "data-lakehouse-${var.env}-${data.aws_caller_identity.current.account_id}"
}

module "kafka" {
  source          = "../../modules/kafka"
  env             = var.env
  vpc_id          = module.vpc.vpc_id
  subnet_ids      = module.vpc.private_subnet_ids
  kafka_version   = "3.6.0"
  broker_count    = 2
  broker_type     = "kafka.t3.small"
}

module "emr" {
  source         = "../../modules/emr"
  env            = var.env
  vpc_id         = module.vpc.vpc_id
  subnet_id      = module.vpc.private_subnet_ids[0]
  s3_bucket_name = module.s3.bucket_name
  spark_version  = "emr-6.15.0"
}

data "aws_caller_identity" "current" {}

variable "aws_region" { default = "us-east-1" }
variable "env"        { default = "dev" }
