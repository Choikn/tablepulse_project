# ---------------------------------------------------------------------------
# Historical Bronze raw-event table
#
# Realtime Bronze has a separate physical layout and a separate Athena table
# (`bronze_events`).  Historical runs are immutable, run-scoped replay inputs,
# so this table deliberately preserves run_id as a required partition. The
# physical partition names are prefixed with part_ because EventEnvelope also
# has top-level run_id and event_type columns.
#
# Querying this table requires `part_run_id = ...`; the injected partition avoids a
# Glue partition entry per run while preventing accidental scans across every
# Historical upload.
# ---------------------------------------------------------------------------
resource "aws_glue_catalog_table" "bronze_historical" {
  name          = "bronze_historical"
  database_name = aws_glue_catalog_database.lake.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    classification                      = "json"
    EXTERNAL                            = "TRUE"
    "projection.enabled"                = "true"
    "projection.part_run_id.type"       = "injected"
    "projection.part_event_type.type"   = "enum"
    "projection.part_event_type.values" = "order_created,inventory_consumed,inventory_received,purchase_order_created"
    "projection.year.type"              = "integer"
    "projection.year.range"             = "2026,2100"
    "projection.year.digits"            = "4"
    "projection.month.type"             = "integer"
    "projection.month.range"            = "1,12"
    "projection.month.digits"           = "2"
    "projection.day.type"               = "integer"
    "projection.day.range"              = "1,31"
    "projection.day.digits"             = "2"
    "storage.location.template"         = "s3://${local.lake_bucket_name}/bronze/historical/run_id=$${part_run_id}/event_type=$${part_event_type}/year=$${year}/month=$${month}/day=$${day}/"
  }

  storage_descriptor {
    location      = "s3://${local.lake_bucket_name}/bronze/historical/"
    input_format  = "org.apache.hadoop.mapred.TextInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"

    ser_de_info {
      serialization_library = "org.openx.data.jsonserde.JsonSerDe"
      parameters = {
        "ignore.malformed.json" = "true"
        "dots.in.keys"          = "false"
        "case.insensitive"      = "true"
      }
    }

    columns {
      name = "schema_version"
      type = "string"
    }
    columns {
      name = "event_id"
      type = "string"
    }
    columns {
      name = "event_type"
      type = "string"
    }
    columns {
      name = "domain"
      type = "string"
    }
    columns {
      name = "source"
      type = "string"
    }
    columns {
      name = "occurred_at"
      type = "string"
    }
    columns {
      name = "run_id"
      type = "string"
    }
    columns {
      name = "ingested_at"
      type = "string"
    }
    columns {
      name = "data"
      type = "string"
    }
  }

  partition_keys {
    name = "part_run_id"
    type = "string"
  }
  partition_keys {
    name = "part_event_type"
    type = "string"
  }
  partition_keys {
    name = "year"
    type = "string"
  }
  partition_keys {
    name = "month"
    type = "string"
  }
  partition_keys {
    name = "day"
    type = "string"
  }
}
