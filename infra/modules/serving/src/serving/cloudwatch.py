"""4개 컴포넌트의 CloudWatch 메트릭 → 상태 카드 (얇은 boto3 래퍼).

메트릭이 없으면(유휴 서비스는 datapoint를 안 냄) 'unknown' — 에러 아님.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

_PERIOD = 300  # 5분


def _q(qid: str, ns: str, metric: str, dims: dict[str, str], stat: str) -> dict:
    return {
        "Id": qid,
        "MetricStat": {
            "Metric": {
                "Namespace": ns,
                "MetricName": metric,
                "Dimensions": [{"Name": k, "Value": v} for k, v in dims.items()],
            },
            "Period": _PERIOD,
            "Stat": stat,
        },
        "ReturnData": True,
    }


def component_health(
    cw,
    *,
    api_id: str,
    kinesis_stream: str,
    settlement_stream: str,
    firehose_stream: str,
    flink_app: str,
    ddb_table: str,
    lookback_minutes: int = 15,
) -> dict:
    now = datetime.now(UTC)
    start = now - timedelta(minutes=lookback_minutes)
    efo_consumer = f"{flink_app}-efo"
    events_source_id = kinesis_stream.replace("-", "_")
    settlement_source_id = settlement_stream.replace("-", "_")

    queries = [
        _q("api_5xx", "AWS/ApiGateway", "5xx", {"ApiId": api_id}, "Sum"),
        _q("api_count", "AWS/ApiGateway", "Count", {"ApiId": api_id}, "Sum"),
        _q(
            "kds_putfail",
            "AWS/Kinesis",
            "PutRecords.FailedRecords",
            {"StreamName": kinesis_stream},
            "Sum",
        ),
        _q(
            "kds_records",
            "AWS/Kinesis",
            "IncomingRecords",
            {"StreamName": kinesis_stream},
            "Sum",
        ),
        _q(
            "kds_bytes",
            "AWS/Kinesis",
            "IncomingBytes",
            {"StreamName": kinesis_stream},
            "Sum",
        ),
        _q(
            "kds_flink_records",
            "AWS/Kinesis",
            "SubscribeToShardEvent.Records",
            {"StreamName": kinesis_stream, "ConsumerName": efo_consumer},
            "Sum",
        ),
        _q(
            "kds_flink_bytes",
            "AWS/Kinesis",
            "SubscribeToShardEvent.Bytes",
            {"StreamName": kinesis_stream, "ConsumerName": efo_consumer},
            "Sum",
        ),
        _q(
            "settlement_putfail",
            "AWS/Kinesis",
            "PutRecords.FailedRecords",
            {"StreamName": settlement_stream},
            "Sum",
        ),
        _q(
            "settlement_records",
            "AWS/Kinesis",
            "IncomingRecords",
            {"StreamName": settlement_stream},
            "Sum",
        ),
        _q(
            "settlement_bytes",
            "AWS/Kinesis",
            "IncomingBytes",
            {"StreamName": settlement_stream},
            "Sum",
        ),
        _q(
            "fh_in_records",
            "AWS/Firehose",
            "DataReadFromKinesisStream.Records",
            {"DeliveryStreamName": firehose_stream},
            "Sum",
        ),
        _q(
            "fh_in_bytes",
            "AWS/Firehose",
            "DataReadFromKinesisStream.Bytes",
            {"DeliveryStreamName": firehose_stream},
            "Sum",
        ),
        _q(
            "fh_s3_records",
            "AWS/Firehose",
            "DeliveryToS3.Records",
            {"DeliveryStreamName": firehose_stream},
            "Sum",
        ),
        _q(
            "fh_s3_success",
            "AWS/Firehose",
            "DeliveryToS3.Success",
            {"DeliveryStreamName": firehose_stream},
            "Average",
        ),
        _q(
            "fh_freshness",
            "AWS/Firehose",
            "DeliveryToS3.DataFreshness",
            {"DeliveryStreamName": firehose_stream},
            "Maximum",
        ),
        _q(
            "flink_events_lag",
            "AWS/KinesisAnalytics",
            "millisBehindLatest",
            {
                "Application": flink_app,
                "Id": events_source_id,
                "Flow": "Input",
            },
            "Maximum",
        ),
        _q(
            "flink_settlement_lag",
            "AWS/KinesisAnalytics",
            "millisBehindLatest",
            {
                "Application": flink_app,
                "Id": settlement_source_id,
                "Flow": "Input",
            },
            "Maximum",
        ),
        _q(
            "flink_restarts",
            "AWS/KinesisAnalytics",
            "fullRestarts",
            {"Application": flink_app},
            "Sum",
        ),
        _q(
            "flink_downtime",
            "AWS/KinesisAnalytics",
            "downtime",
            {"Application": flink_app},
            "Maximum",
        ),
        _q(
            "ddb_throttle",
            "AWS/DynamoDB",
            "ThrottledRequests",
            {"TableName": ddb_table},
            "Sum",
        ),
        _q(
            "ddb_errors",
            "AWS/DynamoDB",
            "SystemErrors",
            {"TableName": ddb_table},
            "Sum",
        ),
        _q(
            "ddb_writes",
            "AWS/DynamoDB",
            "ConsumedWriteCapacityUnits",
            {"TableName": ddb_table},
            "Sum",
        ),
    ]

    resp = cw.get_metric_data(
        MetricDataQueries=queries, StartTime=start, EndTime=now
    )
    results = {r["Id"]: r for r in resp["MetricDataResults"]}

    def latest(qid: str) -> float | None:
        values = results.get(qid, {}).get("Values") or []
        return values[0] if values else None  # CloudWatch는 최신순 반환

    def latest_positive_at(qid: str) -> str | None:
        result = results.get(qid, {})
        observed = [
            timestamp
            for value, timestamp in zip(
                result.get("Values") or [],
                result.get("Timestamps") or [],
                strict=False,
            )
            if value > 0
        ]
        return max(observed).astimezone(UTC).isoformat() if observed else None

    def total(qid: str) -> float:
        return sum(results.get(qid, {}).get("Values") or [])

    # --- API Gateway ---
    api_5xx = total("api_5xx")
    api_count = total("api_count")
    api = {
        "status": "warning" if api_5xx > 0 else ("healthy" if api_count else "unknown"),
        "requests_15m": int(api_count),
        "errors_5xx_15m": int(api_5xx),
    }

    # --- Kinesis ---
    putfail = total("kds_putfail")
    if putfail == 0 and not results.get("kds_records", {}).get("Values"):
        kds_status = "unknown"
    elif putfail > 0:
        kds_status = "critical"
    else:
        kds_status = "healthy"
    kds = {
        "status": kds_status,
        "incoming_records_15m": int(total("kds_records")),
        "incoming_bytes_15m": int(total("kds_bytes")),
        # AWS/Kinesis GetRecords.* is shared by every standard consumer and
        # can count another poll/retry of the same record. Firehose's own
        # DataReadFromKinesisStream.* metric is the authoritative edge count.
        "firehose_read_records_15m": int(total("fh_in_records")),
        "firehose_read_bytes_15m": int(total("fh_in_bytes")),
        "flink_read_records_15m": int(total("kds_flink_records")),
        "flink_read_bytes_15m": int(total("kds_flink_bytes")),
        "last_activity_at": latest_positive_at("kds_records"),
        "put_failed_15m": int(putfail),
    }

    # --- Settlement Kinesis → Flink ---
    settlement_putfail = total("settlement_putfail")
    settlement_records = total("settlement_records")
    settlement_status = (
        "critical"
        if settlement_putfail > 0
        else ("healthy" if settlement_records > 0 else "unknown")
    )
    settlement_kinesis = {
        "status": settlement_status,
        "incoming_records_15m": int(settlement_records),
        "incoming_bytes_15m": int(total("settlement_bytes")),
        "last_activity_at": latest_positive_at("settlement_records"),
        "put_failed_15m": int(settlement_putfail),
    }

    # --- Firehose → Bronze S3 ---
    fh_success = latest("fh_s3_success")
    fh_freshness = latest("fh_freshness")
    fh_in_records = total("fh_in_records")
    fh_s3_records = total("fh_s3_records")
    if fh_success is None and fh_s3_records == 0:
        fh_status = "unknown"
    elif fh_success is not None and fh_success < 1:
        fh_status = "critical"
    elif fh_freshness is not None and fh_freshness > 900:
        fh_status = "warning"
    else:
        fh_status = "healthy"
    firehose = {
        "status": fh_status,
        "incoming_records_15m": int(fh_in_records),
        "delivered_records_15m": int(fh_s3_records),
        "delivery_success": fh_success,
        "data_freshness_seconds": (
            None if fh_freshness is None else int(fh_freshness)
        ),
        "last_delivery_at": latest_positive_at("fh_s3_records"),
    }

    # --- Flink (MSF) ---
    events_lag = latest("flink_events_lag")
    settlement_lag = latest("flink_settlement_lag")
    observed_lags = [lag for lag in (events_lag, settlement_lag) if lag is not None]
    lag = max(observed_lags) if observed_lags else None
    restarts = total("flink_restarts")
    downtime = latest("flink_downtime")
    if lag is None and restarts == 0 and downtime is None:
        fl_status = "unknown"
    elif (downtime or 0) > 0:
        fl_status = "critical"
    elif restarts > 0 or (lag or 0) > 30_000:
        fl_status = "warning"
    else:
        fl_status = "healthy"
    flink = {
        "status": fl_status,
        "millis_behind_latest": None if lag is None else int(lag),
        "events_millis_behind_latest": (
            None if events_lag is None else int(events_lag)
        ),
        "settlement_millis_behind_latest": (
            None if settlement_lag is None else int(settlement_lag)
        ),
        "full_restarts_15m": int(restarts),
        "downtime_ms": None if downtime is None else int(downtime),
        "source_records_15m": int(total("kds_flink_records")),
        "source_bytes_15m": int(total("kds_flink_bytes")),
        "last_source_activity_at": latest_positive_at("kds_flink_records"),
    }

    # --- DynamoDB ---
    throttle = total("ddb_throttle")
    errors = total("ddb_errors")
    ddb = {
        "status": "warning"
        if (throttle > 0 or errors > 0)
        else "healthy",
        "throttled_15m": int(throttle),
        "system_errors_15m": int(errors),
        "writes_15m": int(total("ddb_writes")),
    }

    return {
        "observed_at": now.isoformat(),
        "window_minutes": lookback_minutes,
        "api_gateway": api,
        "kinesis": kds,
        "settlement_kinesis": settlement_kinesis,
        "firehose": firehose,
        "flink": flink,
        "dynamodb": ddb,
    }
