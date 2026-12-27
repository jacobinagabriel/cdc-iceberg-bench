# Option 3: a second bronze from the same Kinesis stream, written by a Kinesis
# streaming table (a "channel" in the API) into an Iceberg table in S3 Tables. No
# Firehose and no Lambda: the stream validates each DMS message against a JSON
# Schema and appends it as one row.
#
# One delivery writes one table, so all six source tables share it: `metadata`
# says which table and operation, `data` and `before` hold the union of their
# columns. Kinesis creates the table on the first delivery and never backfills, so
# the deploy workflow starts the DMS task only after this exists.

locals {
  streaming_table = {
    count     = var.streaming_table_enabled ? 1 : 0
    name      = "${var.name}-st"
    namespace = "${var.prefix}_st"
    table     = "changes"
    log_group = "/aws/kinesis/${var.name}-st"
  }

  # Iceberg/Glue column type → JSON Schema type. Timestamps stay DMS's text (typed in
  # queries): a format DMS doesn't match would send the whole record to the DLQ.
  json_types = {
    string    = "string"
    int       = "integer"
    bigint    = "integer"
    double    = "number"
    timestamp = "string"
  }

  # Every column of every table, once, with its JSON type(s) across the tables.
  column_types = {
    for name in distinct(flatten([for t, cols in var.tables : cols[*].name])) :
    name => distinct(flatten([
      for t, cols in var.tables : [for c in cols : lookup(local.json_types, c.type, "number") if c.name == name]
    ]))
  }

  # A name with more than one type (`id`: uuid in four tables, bigint in two) is
  # declared as a string.
  union_columns = { for name, types in local.column_types : name => length(types) == 1 ? types[0] : "string" }

  row_schema = {
    type       = "object"
    properties = { for name, type in local.union_columns : name => { type = [type, "null"] } }
  }

  change_schema = {
    "$schema" = "http://json-schema.org/draft-07/schema#"
    title     = "DMS change record"
    type      = "object"
    properties = {
      data   = local.row_schema
      before = local.row_schema
      metadata = {
        type = "object"
        properties = {
          # The partition source: Kinesis requires an hourly partition on a
          # timestamptz column, which makes it required. DMS writes ISO 8601 in UTC.
          "timestamp"          = { type = "string", format = "date-time" }
          "record-type"        = { type = ["string", "null"] }
          "operation"          = { type = ["string", "null"] }
          "partition-key-type" = { type = ["string", "null"] }
          "schema-name"        = { type = ["string", "null"] }
          "table-name"         = { type = ["string", "null"] }
          "transaction-id"     = { type = ["integer", "null"] }
          "commit-timestamp"   = { type = ["string", "null"] }
        }
      }
    }
  }
}

# --- Destination -------------------------------------------------------------------

resource "aws_s3tables_table_bucket" "this" {
  count = local.streaming_table.count

  # Table bucket names are per account and Region.
  name = "cdc-iceberg-bench"
  # The table is Kinesis's, not Terraform's: destroy takes it with the bucket.
  # Default encryption: SSE-S3, like the lake bucket.
  force_destroy = true
}

resource "aws_glue_registry" "this" {
  count = local.streaming_table.count

  registry_name = var.name
  description   = "Schemas of the ${var.name} streaming table"
}

resource "aws_glue_schema" "changes" {
  count = local.streaming_table.count

  schema_name       = "${var.name}-changes"
  registry_arn      = aws_glue_registry.this[0].arn
  data_format       = "JSON"
  compatibility     = "NONE"
  schema_definition = jsonencode(local.change_schema)
  description       = "One DMS change message (data, before, metadata) for any of the source tables"
}

resource "aws_cloudwatch_log_group" "streaming_table" {
  #checkov:skip=CKV_AWS_158:Logs of a synthetic workload; the default AWS-owned encryption is enough.
  #checkov:skip=CKV_AWS_338:Short retention on purpose; the stack is destroyed after each benchmark.
  count = local.streaming_table.count

  name              = local.streaming_table.log_group
  retention_in_days = var.log_retention_days
}

# --- Role the delivery assumes ------------------------------------------------------

data "aws_iam_policy_document" "streaming_table_trust" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["kinesis.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }

    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values   = ["arn:aws:kinesis:${local.region}:${local.account_id}:channel/*"]
    }
  }
}

resource "aws_iam_role" "streaming_table" {
  count = local.streaming_table.count

  name                 = local.streaming_table.name
  description          = "Lets the ${local.streaming_table.name} streaming table read Kinesis and write S3 Tables"
  assume_role_policy   = data.aws_iam_policy_document.streaming_table_trust.json
  permissions_boundary = var.permissions_boundary_arn
}

data "aws_iam_policy_document" "streaming_table" {
  count = local.streaming_table.count

  statement {
    sid = "ReadStream"
    actions = [
      "kinesis:DescribeStream",
      "kinesis:DescribeStreamSummary",
      "kinesis:GetRecords",
      "kinesis:GetShardIterator",
      "kinesis:ListShards",
      "kinesis:SubscribeToShard",
    ]
    resources = [aws_kinesis_stream.this.arn]
  }

  statement {
    sid       = "DecryptStream"
    actions   = ["kms:Decrypt"]
    resources = [aws_kms_key.kinesis.arn]
  }

  statement {
    sid = "WriteTable"
    actions = [
      "s3tables:CreateNamespace",
      "s3tables:CreateTable",
      "s3tables:GetTable",
      "s3tables:GetTableBucket",
      "s3tables:GetTableData",
      "s3tables:GetTableMetadataLocation",
      "s3tables:PutTableData",
      "s3tables:PutTableRecordExpirationConfiguration",
      "s3tables:TagResource",
      "s3tables:UpdateTableMetadataLocation",
    ]
    resources = [
      aws_s3tables_table_bucket.this[0].arn,
      "${aws_s3tables_table_bucket.this[0].arn}/table/*",
    ]
  }

  statement {
    sid     = "ReadSchema"
    actions = ["glue:GetSchemaVersion"]
    resources = [
      aws_glue_registry.this[0].arn,
      aws_glue_schema.changes[0].arn,
    ]
  }

  statement {
    sid       = "DeadLetterQueue"
    actions   = ["s3:PutObject", "s3:AbortMultipartUpload"]
    resources = ["${var.bucket_arn}/streaming-table-errors/*"]
  }

  statement {
    sid       = "DeadLetterQueueBucket"
    actions   = ["s3:ListBucket", "s3:ListBucketMultipartUploads", "s3:GetBucketLocation"]
    resources = [var.bucket_arn]
  }

  statement {
    sid       = "Logs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents", "logs:DescribeLogStreams"]
    resources = ["${aws_cloudwatch_log_group.streaming_table[0].arn}:*"]
  }
}

resource "aws_iam_role_policy" "streaming_table" {
  count = local.streaming_table.count

  name   = "streaming-table-delivery"
  role   = aws_iam_role.streaming_table[0].id
  policy = data.aws_iam_policy_document.streaming_table[0].json
}

# --- The delivery ---------------------------------------------------------------------

resource "awscc_kinesis_channel" "this" {
  count = local.streaming_table.count

  channel_name               = local.streaming_table.name
  service_execution_role_arn = aws_iam_role.streaming_table[0].arn

  stream_configuration_list = [{
    stream_arn = aws_kinesis_stream.this.arn
    record_configuration = {
      record_format_type = "JSON"
      gsr_schema_arn     = aws_glue_schema.changes[0].arn
    }
  }]

  s3_tables_destination_configuration = {
    data_freshness_in_seconds = var.streaming_table_freshness_seconds
    dead_letter_queue_s3_configuration = {
      bucket_arn            = var.bucket_arn
      error_output_prefix   = "streaming-table-errors/"
      expected_bucket_owner = local.account_id
    }
    s3_tables_configuration_list = [{
      table_bucket_arn = aws_s3tables_table_bucket.this[0].arn
      namespace        = local.streaming_table.namespace
      table_name       = local.streaming_table.table
      compression_type = "ZSTD"
      # Required by Kinesis (CreateChannel fails with "PartitionSpec is required"),
      # and only TIME_HOUR on a timestamptz column. DMS has no top-level timestamp, so
      # the nested metadata.timestamp.
      partition_spec = {
        partition_fields = [{
          source_name = "metadata.timestamp"
          transform   = "TIME_HOUR"
        }]
      }
    }]
  }

  logging_configuration = {
    cloudwatch_logs = {
      enabled         = true
      log_group_name  = aws_cloudwatch_log_group.streaming_table[0].name
      log_stream_name = "DestinationDelivery"
    }
  }

  tags = [
    { key = "Project", value = "cdc-bench" },
    { key = "Repo", value = "cdc-iceberg-bench" },
    { key = "Pipeline", value = "dms_stream_st" },
  ]

  depends_on = [aws_iam_role_policy.streaming_table]
}
