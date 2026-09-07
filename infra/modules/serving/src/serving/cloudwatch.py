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
    flink_app: str,
    ddb_table: str,
    lookback_minutes: int = 15,
) -> dict:
    now = datetime.now(UTC)
    start = now - timedelta(minutes=lookback_minutes)

    queries = [
        _q("api_5xx", "AWS/ApiGateway", "5xx", {"ApiId": api_id}, "Sum"),
        _q("api_count", "AWS/ApiGateway", "Count", {"ApiId": api_id}, "Sum"),
        _q(
            "kds_age",
            "AWS/Kinesis",
            "GetRecords.IteratorAgeMilliseconds",
            {"StreamName": kinesis_stream},
            "Maximum",
        ),
        _q(
            "kds_putfail",
            "AWS/Kinesis",
            "PutRecords.FailedRecords",
            {"StreamName": kinesis_stream},
            "Sum",
        ),
        _q(
            "flink_lag",
            "AWS/KinesisAnalytics",
            "millisBehindLatest",
            {"Application": flink_app},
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
    ]

    resp = cw.get_metric_data(
        MetricDataQueries=queries, StartTime=start, EndTime=now
    )
    vals: dict[str, list[float]] = {
        r["Id"]: list(r["Values"]) for r in resp["MetricDataResults"]
    }

    def latest(qid: str) -> float | None:
        v = vals.get(qid) or []
        return v[0] if v else None  # CloudWatch는 최신순 반환

    def total(qid: str) -> float:
        return sum(vals.get(qid) or [])

    # --- API Gateway ---
    api_5xx = total("api_5xx")
    api_count = total("api_count")
    api = {
        "status": "warning" if api_5xx > 0 else ("healthy" if api_count else "unknown"),
        "requests_15m": int(api_count),
        "errors_5xx_15m": int(api_5xx),
    }

    # --- Kinesis ---
    age = latest("kds_age")
    putfail = total("kds_putfail")
    if age is None and putfail == 0:
        kds_status = "unknown"
    elif (age or 0) > 600_000 or putfail > 0:
        kds_status = "critical"
    elif (age or 0) > 60_000:
        kds_status = "warning"
    else:
        kds_status = "healthy"
    kds = {
        "status": kds_status,
        "iterator_age_ms": None if age is None else int(age),
        "put_failed_15m": int(putfail),
    }

    # --- Flink (MSF) ---
    lag = latest("flink_lag")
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
        "full_restarts_15m": int(restarts),
        "downtime_ms": None if downtime is None else int(downtime),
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
    }

    return {
        "api_gateway": api,
        "kinesis": kds,
        "flink": flink,
        "dynamodb": ddb,
    }
