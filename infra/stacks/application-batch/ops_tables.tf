# ---------------------------------------------------------------------------
# TRE-32: ops_processing_run — append-only Processing Traceability log
#
# Every Silver ETL Lambda invocation (the daily realtime_date/historical_run
# batch, and every individual Historical rebuild phase) writes exactly one
# JSON Lines row here, success or failure -- see
# infra/modules/compute/lambda_src/silver_etl/ops_log.py for the writer and
# the full rationale. This table is deliberately NOT the same thing as the
# rebuild manifest at system/batch-artifacts/silver-rebuild/*/manifest.json:
# the manifest is one JSON object per processing_run_id that gets overwritten
# as a rebuild progresses (it exists purely so a rebuild can resume/roll
# back); this table is append-only and spans every run and every phase,
# forever, so it can be queried by Athena across runs.
#
# Path this table must stay compatible with (see ops_log.py):
#   ops/processing_run/run_date=YYYY-MM-DD/{processing_run_id}-{phase}-{request_id}.jsonl
#
# `run_date` is a `date`-type partition projection (not the year/month/day
# triple bronze_historical.tf uses) because the physical path here already
# has a single YYYY-MM-DD segment - a `date` projection maps onto it exactly.
# It is the UTC date the row was WRITTEN, not the batch's target_date /
# historical_run_id, and exists only to bound Athena scans.
#
# `counts` is stored as a JSON-encoded string column rather than a nested
# struct: the daily batch's result shape (read_counts/skipped_counts/
# mapped_counts/deduped_counts/written) and a rebuild phase's manifest-
# derived response (status/published_facts/manifest_key/...) don't share a
# schema, and forcing one would fight every future change to either shape.
# Query it with e.g. json_extract(counts, '$.written.fact_order.rows_inserted').
#
# No new IAM policy is needed for this table: the Silver ETL Lambda's
# execution role (aws_iam_policy.batch_lake_execution in main.tf) already
# grants list/get/put/delete on ops/* (added before TRE-32, originally for
# TRE-45's ops/gold-smoke/ evidence files).
# ---------------------------------------------------------------------------
resource "aws_glue_catalog_table" "ops_processing_run" {
  name          = "ops_processing_run"
  database_name = aws_glue_catalog_database.lake.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    classification               = "json"
    EXTERNAL                     = "TRUE"
    "projection.enabled"         = "true"
    "projection.run_date.type"   = "date"
    "projection.run_date.range"  = "2026-09-01,NOW"
    "projection.run_date.format" = "yyyy-MM-dd"
    "storage.location.template"  = "s3://${local.lake_bucket_name}/ops/processing_run/run_date=$${run_date}/"
  }

  storage_descriptor {
    location      = "s3://${local.lake_bucket_name}/ops/processing_run/"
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
      name = "processing_run_id"
      type = "string"
    }
    columns {
      name = "phase"
      type = "string"
    }
    columns {
      name = "status"
      type = "string"
    }
    columns {
      name = "started_at"
      type = "string"
    }
    columns {
      name = "finished_at"
      type = "string"
    }
    columns {
      name = "request_id"
      type = "string"
    }
    columns {
      name = "input_mode"
      type = "string"
    }
    columns {
      name = "target_date"
      type = "string"
    }
    columns {
      name = "historical_run_id"
      type = "string"
    }
    columns {
      name = "execution_id"
      type = "string"
    }
    columns {
      name = "counts"
      type = "string"
    }
    columns {
      name = "error"
      type = "string"
    }
  }

  partition_keys {
    name = "run_date"
    type = "string"
  }
}
