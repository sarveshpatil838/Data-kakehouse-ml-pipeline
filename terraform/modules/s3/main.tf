resource "aws_s3_bucket" "data_lake" {
  bucket = var.bucket_name
}

resource "aws_s3_bucket_versioning" "data_lake" {
  bucket = aws_s3_bucket.data_lake.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "data_lake" {
  bucket = aws_s3_bucket.data_lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "aws:kms"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "data_lake" {
  bucket = aws_s3_bucket.data_lake.id
  rule {
    id     = "bronze-transition"
    status = "Enabled"
    filter { prefix = "bronze/" }
    transition { days = 30; storage_class = "STANDARD_IA" }
    transition { days = 90; storage_class = "GLACIER" }
  }
}

resource "aws_s3_object" "zones" {
  for_each = toset(["bronze/", "silver/", "gold/", "ml/", "emr-logs/"])
  bucket   = aws_s3_bucket.data_lake.id
  key      = each.value
  content  = ""
}

variable "bucket_name" {}
variable "env"         {}
output "bucket_name"  { value = aws_s3_bucket.data_lake.bucket }
output "bucket_arn"   { value = aws_s3_bucket.data_lake.arn }
