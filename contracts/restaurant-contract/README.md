# Restaurant Event Contract v1

This workspace package is the single contract source used by the Generator and
the Restaurant Backend. It contains `EventEnvelope`, Restaurant validation,
local Avro schema lookup, and JSON/Avro serializers; it contains no Generator
or Backend orchestration.

Version policy:

- `1.0`: 현재 개발 단계의 Contract입니다. Contract freeze 전에는 required field를
  포함한 schema 변경을 같은 v1 안에서 적용할 수 있습니다.
- Contract가 외부/운영 consumer와 안정적으로 연동된 뒤에는 required field, 이름, 타입,
  의미 또는 wire representation을 바꾸는 breaking change에 major version을 올립니다.

현재 v1의 모든 `EventEnvelope`에는 required `source`가 포함됩니다. `source`는
Canonical Event를 최초 생성한 logical producer이며 `historical-generator` 또는
`backend`입니다. Kinesis, Firehose, S3 같은 transport/storage component는 `source`가
아니며 별도 ingestion metadata의 책임입니다.

`ingested_at`도 EventEnvelope v1의 field가 아닙니다. 이는 Canonical Event 생성 시각이
아닌 Data Platform ingestion boundary 시각으로, Realtime은 Outbox Worker가 publish record를
만들 때, Historical은 S3 uploader가 Bronze upload artifact를 만들 때 추가합니다.

Decimal values use canonical strings in v1. Schemaless Avro bytes require
external `domain + event_type` routing to locate the matching schema.
