# ---------------------------------------------------------------------------
# TRE-26: Silver Iceberg Fact 테이블 정의
#
# Bronze -> Silver 변환 결과가 적재될 5개 Canonical Fact 테이블을
# TRE-44가 만든 Glue Catalog Database(tablepulse_dev_lake)에 Iceberg 포맷으로 등록한다.
#
# 스키마/Grain 출처: docs/data-processing/02-bronze-to-silver.md
#
# 파티션: occurred_at 기준 day() hidden partition (Iceberg partition evolution 지원)
# 재실행 정책: 동일 event_id(fact_order_item은 order_id+menu_id) 재처리 방지는
#             각 테이블 schema에 지정한 identifier_field_ids를 이용한
#             pyiceberg Table.upsert()가 담당한다(Silver ETL Lambda).
#             별도 idempotency ledger(DynamoDB 등)는 두지 않는다 - Iceberg
#             테이블 자체가 idempotency의 Source of Truth.
#
# 주의: identifier_field_ids를 처음(schema_id = 0으로 CREATE된 테이블)에
#       추가했더니 Glue가 이미 존재하는 schema_id=0을 그대로 재사용하면서
#       identifier-field-ids를 실제 metadata.json에 반영하지 않는 문제를
#       확인했다(AWS Glue Iceberg CreateTable/UpdateTable API의 한계로
#       보임 - S3의 실제 .metadata.json으로 직접 확인함). 그래서
#       identifier_field_ids를 추가하는 스키마 변경은 schema_id를 반드시
#       증가시켜서 Glue가 새 스키마 버전으로 인식하게 해야 한다.
# processing_run_id: Bronze lineage용 run_id와는 별개로, 이 Fact를 만든
#                     Step Functions Execution ID를 기록한다.
#
# 주의: aws_glue_catalog_table의 Iceberg partition transform(day/bucket 등)은
#       open_table_format_input.iceberg_input.iceberg_table_input의
#       field-id 기반 schema/partition_spec으로만 선언 가능하다(구 partition_keys
#       블록으로는 Iceberg 파티션을 만들 수 없음 - AWS provider 6.36.0+ 필요).
#       이 스택은 provider "~> 6.0"만 고정돼 있어 실제 resolve된 버전이
#       6.36.0 이상인지 `terraform providers` / `.terraform.lock.hcl`로
#       반드시 확인해줘. 그 미만이면 이 리소스들은 apply 시 실패한다.
#
# quantity/decimal 필드의 precision/scale(decimal(18,4))은 Contract에 명시가
# 없어 임의로 정한 값이다 - 실제 운영 재고/발주 수량 규모에 맞는지 팀 확인 필요.
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Grain: order_id (주문 1건)
# ---------------------------------------------------------------------------
resource "aws_glue_catalog_table" "fact_order" {
  name          = "fact_order"
  database_name = aws_glue_catalog_database.lake.name

  open_table_format_input {
    iceberg_input {
      metadata_operation = "CREATE"
      version            = 2

      iceberg_table_input {
        location = "s3://${local.lake_bucket_name}/silver/fact_order/"

        schema {
          # TRE-26: 원래 identifier_field_ids=[5](event_id)였다가, 같은
          # order_id를 다른 event_id가 주장할 때 fact_order에 중복 행이
          # 생기는 문제가 발견돼 문서(02-bronze-to-silver.md)의 Grain인
          # order_id(필드 1)로 변경. Glue Iceberg는 identifier_field_ids만
          # 바꾸고 schema_id를 그대로 두면 변경을 반영 안 하는 문제가 있어서
          # (위 파일 상단 주의 참고) schema_id도 2 -> 3으로 올린다.
          schema_id            = 3
          type                 = "struct"
          identifier_field_ids = [1]

          fields {
            id       = 1
            name     = "order_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 2
            name     = "store_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 3
            name     = "total_amount"
            type     = jsonencode("long")
            required = true
          }

          fields {
            id       = 4
            name     = "occurred_at"
            type     = jsonencode("timestamptz")
            required = true
          }

          fields {
            id       = 5
            name     = "event_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 6
            name     = "source"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 7
            name     = "run_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 8
            name     = "event_schema_version"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 9
            name     = "ingested_at"
            type     = jsonencode("timestamptz")
            required = true
          }

          fields {
            id       = 10
            name     = "processed_at"
            type     = jsonencode("timestamptz")
            required = true
          }

          fields {
            id       = 11
            name     = "processing_run_id"
            type     = jsonencode("string")
            required = true
          }
        }

        partition_spec {
          spec_id = 0
          fields {
            name      = "occurred_date"
            source_id = 4
            transform = "day"
          }
        }
      }
    }
  }
}


# ---------------------------------------------------------------------------
# Grain: order_id + menu_id
# ---------------------------------------------------------------------------
resource "aws_glue_catalog_table" "fact_order_item" {
  name          = "fact_order_item"
  database_name = aws_glue_catalog_database.lake.name

  open_table_format_input {
    iceberg_input {
      metadata_operation = "CREATE"
      version            = 2

      iceberg_table_input {
        location = "s3://${local.lake_bucket_name}/silver/fact_order_item/"

        schema {
          schema_id            = 2
          type                 = "struct"
          identifier_field_ids = [1, 3]

          fields {
            id       = 1
            name     = "order_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 2
            name     = "store_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 3
            name     = "menu_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 4
            name     = "quantity"
            type     = jsonencode("long")
            required = true
          }

          fields {
            id       = 5
            name     = "unit_price"
            type     = jsonencode("long")
            required = true
          }

          fields {
            id       = 6
            name     = "occurred_at"
            type     = jsonencode("timestamptz")
            required = true
          }

          fields {
            id       = 7
            name     = "event_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 8
            name     = "source"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 9
            name     = "run_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 10
            name     = "event_schema_version"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 11
            name     = "ingested_at"
            type     = jsonencode("timestamptz")
            required = true
          }

          fields {
            id       = 12
            name     = "processed_at"
            type     = jsonencode("timestamptz")
            required = true
          }

          fields {
            id       = 13
            name     = "processing_run_id"
            type     = jsonencode("string")
            required = true
          }
        }

        partition_spec {
          spec_id = 0
          fields {
            name      = "occurred_date"
            source_id = 6
            transform = "day"
          }
        }
      }
    }
  }
}


# ---------------------------------------------------------------------------
# Grain: event_id (재고 mutation을 발생시킨 Event 1건)
# inventory_consumed -> movement_type=CONSUMPTION, quantity_delta = -consumed_quantity
# inventory_received -> movement_type=RECEIPT,     quantity_delta = +received_quantity
# ---------------------------------------------------------------------------
resource "aws_glue_catalog_table" "fact_inventory_movement" {
  name          = "fact_inventory_movement"
  database_name = aws_glue_catalog_database.lake.name

  open_table_format_input {
    iceberg_input {
      metadata_operation = "CREATE"
      version            = 2

      iceberg_table_input {
        location = "s3://${local.lake_bucket_name}/silver/fact_inventory_movement/"

        schema {
          schema_id            = 2
          type                 = "struct"
          identifier_field_ids = [1]

          fields {
            id       = 1
            name     = "event_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 2
            name     = "store_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 3
            name     = "ingredient_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 4
            name     = "inventory_sequence"
            type     = jsonencode("long")
            required = true
          }

          fields {
            id       = 5
            name     = "movement_type"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 6
            name     = "quantity_delta"
            type     = jsonencode("decimal(18,4)")
            required = true
          }

          fields {
            id       = 7
            name     = "remaining_quantity"
            type     = jsonencode("decimal(18,4)")
            required = true
          }

          fields {
            id       = 8
            name     = "unit"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 9
            name     = "order_id"
            type     = jsonencode("string")
            required = false
          }

          fields {
            id       = 10
            name     = "purchase_order_id"
            type     = jsonencode("string")
            required = false
          }

          fields {
            id       = 11
            name     = "occurred_at"
            type     = jsonencode("timestamptz")
            required = true
          }

          fields {
            id       = 12
            name     = "source"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 13
            name     = "run_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 14
            name     = "event_schema_version"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 15
            name     = "ingested_at"
            type     = jsonencode("timestamptz")
            required = true
          }

          fields {
            id       = 16
            name     = "processed_at"
            type     = jsonencode("timestamptz")
            required = true
          }

          fields {
            id       = 17
            name     = "processing_run_id"
            type     = jsonencode("string")
            required = true
          }
        }

        partition_spec {
          spec_id = 0
          fields {
            name      = "occurred_date"
            source_id = 11
            transform = "day"
          }
        }
      }
    }
  }
}


# ---------------------------------------------------------------------------
# Grain: purchase_order_id
# ---------------------------------------------------------------------------
resource "aws_glue_catalog_table" "fact_purchase_order" {
  name          = "fact_purchase_order"
  database_name = aws_glue_catalog_database.lake.name

  open_table_format_input {
    iceberg_input {
      metadata_operation = "CREATE"
      version            = 2

      iceberg_table_input {
        location = "s3://${local.lake_bucket_name}/silver/fact_purchase_order/"

        schema {
          # TRE-26: 원래 identifier_field_ids=[10](event_id)였다가, 같은
          # purchase_order_id를 다른 event_id가 주장할 때 fact_purchase_order에
          # 중복 행이 생기는 문제가 발견돼 문서(02-bronze-to-silver.md)의
          # Grain인 purchase_order_id(필드 1)로 변경. schema_id도 fact_order와
          # 같은 이유로 2 -> 3으로 올린다.
          schema_id            = 3
          type                 = "struct"
          identifier_field_ids = [1]

          fields {
            id       = 1
            name     = "purchase_order_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 2
            name     = "store_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 3
            name     = "supplier_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 4
            name     = "ingredient_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 5
            name     = "ordered_quantity"
            type     = jsonencode("decimal(18,4)")
            required = true
          }

          fields {
            id       = 6
            name     = "unit"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 7
            name     = "expected_at"
            type     = jsonencode("timestamptz")
            required = true
          }

          fields {
            id       = 8
            name     = "purchase_order_sequence"
            type     = jsonencode("long")
            required = true
          }

          fields {
            id       = 9
            name     = "occurred_at"
            type     = jsonencode("timestamptz")
            required = true
          }

          fields {
            id       = 10
            name     = "event_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 11
            name     = "source"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 12
            name     = "run_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 13
            name     = "event_schema_version"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 14
            name     = "ingested_at"
            type     = jsonencode("timestamptz")
            required = true
          }

          fields {
            id       = 15
            name     = "processed_at"
            type     = jsonencode("timestamptz")
            required = true
          }

          fields {
            id       = 16
            name     = "processing_run_id"
            type     = jsonencode("string")
            required = true
          }
        }

        partition_spec {
          spec_id = 0
          fields {
            name      = "occurred_date"
            source_id = 9
            transform = "day"
          }
        }
      }
    }
  }
}


# ---------------------------------------------------------------------------
# Grain: event_id (inventory_received Event 1건)
# 같은 inventory_received Event는 fact_inventory_movement(RECEIPT) 행도 동시에 만든다.
# ---------------------------------------------------------------------------
resource "aws_glue_catalog_table" "fact_receipt" {
  name          = "fact_receipt"
  database_name = aws_glue_catalog_database.lake.name

  open_table_format_input {
    iceberg_input {
      metadata_operation = "CREATE"
      version            = 2

      iceberg_table_input {
        location = "s3://${local.lake_bucket_name}/silver/fact_receipt/"

        schema {
          schema_id            = 2
          type                 = "struct"
          identifier_field_ids = [1]

          fields {
            id       = 1
            name     = "event_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 2
            name     = "purchase_order_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 3
            name     = "store_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 4
            name     = "supplier_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 5
            name     = "ingredient_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 6
            name     = "received_quantity"
            type     = jsonencode("decimal(18,4)")
            required = true
          }

          fields {
            id       = 7
            name     = "unit"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 8
            name     = "remaining_quantity"
            type     = jsonencode("decimal(18,4)")
            required = true
          }

          fields {
            id       = 9
            name     = "inventory_sequence"
            type     = jsonencode("long")
            required = true
          }

          fields {
            id       = 10
            name     = "purchase_order_sequence"
            type     = jsonencode("long")
            required = true
          }

          fields {
            id       = 11
            name     = "occurred_at"
            type     = jsonencode("timestamptz")
            required = true
          }

          fields {
            id       = 12
            name     = "source"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 13
            name     = "run_id"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 14
            name     = "event_schema_version"
            type     = jsonencode("string")
            required = true
          }

          fields {
            id       = 15
            name     = "ingested_at"
            type     = jsonencode("timestamptz")
            required = true
          }

          fields {
            id       = 16
            name     = "processed_at"
            type     = jsonencode("timestamptz")
            required = true
          }

          fields {
            id       = 17
            name     = "processing_run_id"
            type     = jsonencode("string")
            required = true
          }
        }

        partition_spec {
          spec_id = 0
          fields {
            name      = "occurred_date"
            source_id = 11
            transform = "day"
          }
        }
      }
    }
  }
}


# ---------------------------------------------------------------------------
# Outputs
# ---------------------------------------------------------------------------
output "silver_fact_tables" {
  description = "TRE-26 Silver Iceberg Fact 테이블 이름 목록"
  value = [
    aws_glue_catalog_table.fact_order.name,
    aws_glue_catalog_table.fact_order_item.name,
    aws_glue_catalog_table.fact_inventory_movement.name,
    aws_glue_catalog_table.fact_purchase_order.name,
    aws_glue_catalog_table.fact_receipt.name,
  ]
}
