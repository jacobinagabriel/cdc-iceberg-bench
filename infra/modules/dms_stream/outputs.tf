output "replication_task_arn" {
  description = "DMS task of this pipeline"
  value       = aws_dms_replication_task.this.replication_task_arn
}

output "target_endpoint_arn" {
  description = "DMS Kinesis target endpoint"
  value       = aws_dms_endpoint.kinesis.endpoint_arn
}

output "kinesis_stream_name" {
  description = "Kinesis stream between DMS and Firehose"
  value       = aws_kinesis_stream.this.name
}

output "firehose_stream_names" {
  description = "Firehose stream per layer"
  value       = { for k, s in aws_kinesis_firehose_delivery_stream.this : k => s.name }
}

output "databases" {
  description = "Glue database per layer"
  value       = local.databases
}

output "streaming_table" {
  description = "Option 3: the S3 Tables bronze table (Athena catalog, namespace, table), or null when disabled"
  value = var.streaming_table_enabled ? {
    catalog      = "s3tablescatalog/${aws_s3tables_table_bucket.this[0].name}"
    namespace    = local.streaming_table.namespace
    table        = local.streaming_table.table
    channel_arn  = awscc_kinesis_channel.this[0].channel_arn
    table_bucket = aws_s3tables_table_bucket.this[0].arn
  } : null
}
