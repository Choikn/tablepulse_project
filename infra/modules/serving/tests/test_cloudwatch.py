from datetime import UTC, datetime

from serving.cloudwatch import component_health


class FakeCloudWatch:
    def get_metric_data(self, **_kwargs):
        now = datetime(2026, 9, 8, 8, 0, tzinfo=UTC)
        values = {
            "api_count": [3],
            "api_5xx": [0],
            "kds_putfail": [0],
            "kds_records": [2],
            "kds_bytes": [120],
            "settlement_putfail": [0],
            "settlement_records": [1],
            "settlement_bytes": [80],
            "fh_in_records": [2],
            "fh_in_bytes": [120],
            "fh_s3_records": [2],
            "fh_s3_success": [1],
            "fh_freshness": [42],
            "flink_lag": [0],
            "flink_restarts": [0],
            "flink_downtime": [0],
            "ddb_throttle": [0],
            "ddb_errors": [0],
            "ddb_writes": [4],
        }
        return {
            "MetricDataResults": [
                {"Id": key, "Values": value, "Timestamps": [now]}
                for key, value in values.items()
            ]
        }


def test_component_health_includes_recent_activity() -> None:
    result = component_health(
        FakeCloudWatch(),
        api_id="api",
        kinesis_stream="events",
        settlement_stream="settlement",
        firehose_stream="bronze",
        flink_app="flink",
        ddb_table="table",
    )

    assert result["window_minutes"] == 15
    assert result["kinesis"]["incoming_records_15m"] == 2
    assert result["kinesis"]["incoming_bytes_15m"] == 120
    assert result["kinesis"]["last_activity_at"] == "2026-09-08T08:00:00+00:00"
    assert result["firehose"]["incoming_records_15m"] == 2
    assert result["firehose"]["delivered_records_15m"] == 2
    assert result["firehose"]["delivery_success"] == 1
    assert result["firehose"]["data_freshness_seconds"] == 42
    assert result["settlement_kinesis"]["incoming_records_15m"] == 1
    assert result["settlement_kinesis"]["incoming_bytes_15m"] == 80
    assert result["settlement_kinesis"]["put_failed_15m"] == 0
    assert result["dynamodb"]["writes_15m"] == 4
