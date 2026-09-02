output "kinesis_stream_name" {
  value = aws_kinesis_stream.events.name
}

output "kinesis_stream_arn" {
  value = aws_kinesis_stream.events.arn
}

output "firehose_delivery_stream_name" {
  value = aws_kinesis_firehose_delivery_stream.bronze.name
}

output "firehose_delivery_stream_arn" {
  value = aws_kinesis_firehose_delivery_stream.bronze.arn
}

output "bronze_prefix" {
  value = "bronze/"
}

output "bronze_invalid_prefix" {
  value = "bronze_invalid/"
}
