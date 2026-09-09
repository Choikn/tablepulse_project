from datetime import UTC, datetime, timedelta

from serving.cloudwatch import component_health


class FakeCloudWatch:
    def __init__(self) -> None:
        self.request = None

    def get_metric_data(self, **_kwargs):
        self.request = _kwargs
        now = datetime(2026, 9, 8, 8, 0, tzinfo=UTC)
        values = {
            "api_count": [3],
            "api_5xx": [0],
            "kds_putfail": [0],
            "kds_records": [2],
            "kds_bytes": [120],
            "kds_flink_records": [0, 2],
            "kds_flink_bytes": [120],
            "settlement_putfail": [0],
            "settlement_records": [1],
            "settlement_bytes": [80],
            "fh_in_records": [2],
            "fh_in_bytes": [120],
            "fh_s3_records": [2],
            "fh_s3_success": [1],
            "fh_freshness": [42],
            "flink_events_lag": [0],
            "flink_settlement_lag": [0],
            "flink_restarts": [0],
            "flink_downtime": [0],
            "ddb_throttle": [0],
            "ddb_errors": [0],
            "ddb_writes": [4],
        }
        results = []
        for key, value in values.items():
            timestamps = [now] * len(value)
            if key == "kds_flink_records":
                timestamps = [now, now - timedelta(minutes=5)]
            results.append({"Id": key, "Values": value, "Timestamps": timestamps})
        return {"MetricDataResults": results}


def test_component_health_includes_recent_activity() -> None:
    cloudwatch = FakeCloudWatch()
    result = component_health(
        cloudwatch,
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
    assert result["kinesis"]["firehose_read_records_15m"] == 2
    assert result["kinesis"]["flink_read_records_15m"] == 2
    assert result["kinesis"]["last_activity_at"] == "2026-09-08T08:00:00+00:00"
    assert result["firehose"]["incoming_records_15m"] == 2
    assert result["firehose"]["delivered_records_15m"] == 2
    assert result["firehose"]["delivery_success"] == 1
    assert result["firehose"]["data_freshness_seconds"] == 42
    assert result["settlement_kinesis"]["incoming_records_15m"] == 1
    assert result["settlement_kinesis"]["incoming_bytes_15m"] == 80
    assert result["settlement_kinesis"]["put_failed_15m"] == 0
    assert result["flink"]["source_records_15m"] == 2
    assert result["flink"]["last_source_activity_at"] == (
        "2026-09-08T07:55:00+00:00"
    )
    assert result["flink"]["events_millis_behind_latest"] == 0
    assert result["flink"]["settlement_millis_behind_latest"] == 0
    assert result["dynamodb"]["writes_15m"] == 4

    queries = {
        query["Id"]: query["MetricStat"]["Metric"]
        for query in cloudwatch.request["MetricDataQueries"]
    }
    assert queries["fh_in_records"]["MetricName"] == (
        "DataReadFromKinesisStream.Records"
    )
    assert "kds_firehose_records" not in queries
    assert queries["kds_flink_records"]["Dimensions"] == [
        {"Name": "StreamName", "Value": "events"},
        {"Name": "ConsumerName", "Value": "flink-efo"},
    ]
    assert queries["flink_events_lag"]["Dimensions"] == [
        {"Name": "Application", "Value": "flink"},
        {"Name": "Id", "Value": "events"},
        {"Name": "Flow", "Value": "Input"},
    ]
