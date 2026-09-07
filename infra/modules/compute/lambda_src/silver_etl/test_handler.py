"""Focused contract tests for Silver ETL Bronze input selection.

Run inside the Silver ETL Lambda image because pyarrow/pyiceberg are image
dependencies rather than repository-wide Python dependencies:

  docker build -t tablepulse-silver-etl-test .
  docker run --rm --entrypoint python \
    -e LAKE_BUCKET_NAME=test-lake -e GLUE_DATABASE_NAME=test_lake \
    -v "$PWD/test_handler.py:/tests/test_handler.py:ro" \
    tablepulse-silver-etl-test /tests/test_handler.py
"""

from __future__ import annotations

import os
import sys
import unittest
from datetime import datetime, timezone
from decimal import Decimal

os.environ.setdefault("AWS_EC2_METADATA_DISABLED", "true")
os.environ.setdefault("AWS_DEFAULT_REGION", "ca-central-1")
os.environ.setdefault("LAKE_BUCKET_NAME", "test-lake")
os.environ.setdefault("GLUE_DATABASE_NAME", "test_lake")

sys.path.insert(0, "/var/task")
import handler


class _Context:
    aws_request_id = "lambda-request-id"


class _S3Success:
    def __init__(self) -> None:
        self.head_calls: list[dict] = []

    def head_object(self, **kwargs) -> dict:
        self.head_calls.append(kwargs)
        return {}


class _S3Missing:
    def head_object(self, **kwargs) -> dict:
        raise RuntimeError("not found")


class BronzeInputTests(unittest.TestCase):
    def setUp(self) -> None:
        self.original_s3 = handler.s3

    def tearDown(self) -> None:
        handler.s3 = self.original_s3

    def test_realtime_date_remains_default_input(self) -> None:
        input_ = handler._resolve_bronze_input(
            {"target_date": "2026-09-05", "processing_run_id": "realtime-smoke"},
            _Context(),
        )

        self.assertEqual(input_.input_mode, "realtime_date")
        self.assertEqual(input_.target_date, "2026-09-05")
        self.assertIsNone(input_.historical_run_id)
        self.assertEqual(
            handler._bronze_prefixes(input_, "order_created"),
            ("bronze/event_type=order_created/source=realtime/year=2026/month=09/day=05/",),
        )

    def test_historical_run_requires_success_marker_and_uses_run_prefix(self) -> None:
        fake_s3 = _S3Success()
        handler.s3 = fake_s3

        input_ = handler._resolve_bronze_input(
            {
                "input_mode": "historical_run",
                "historical_run_id": "20260801-34",
                "processing_run_id": "historical-smoke-01",
            },
            _Context(),
        )

        self.assertEqual(input_.historical_run_id, "20260801-34")
        self.assertEqual(
            fake_s3.head_calls,
            [
                {
                    "Bucket": "test-lake",
                    "Key": "bronze/historical/run_id=20260801-34/_SUCCESS",
                }
            ],
        )
        self.assertEqual(
            handler._bronze_prefixes(input_, "inventory_received"),
            (
                (
                    "bronze/historical/run_id=20260801-34/"
                    "event_type=inventory_received/"
                ),
            ),
        )

    def test_bronze_sources_maps_every_event_type_to_its_prefixes(self) -> None:
        input_ = handler._resolve_bronze_input(
            {"target_date": "2026-09-05", "processing_run_id": "realtime-smoke"},
            _Context(),
        )

        sources = handler._bronze_sources(input_)

        self.assertEqual(set(sources.keys()), set(handler.EVENT_TYPES))
        for event_type in handler.EVENT_TYPES:
            self.assertEqual(
                sources[event_type], handler._bronze_prefixes(input_, event_type)
            )
        self.assertEqual(
            sources["order_created"],
            ("bronze/event_type=order_created/source=realtime/year=2026/month=09/day=05/",),
        )

    def test_incomplete_historical_run_is_rejected(self) -> None:
        handler.s3 = _S3Missing()

        with self.assertRaisesRegex(ValueError, "not publish-complete"):
            handler._resolve_bronze_input(
                {"input_mode": "historical_run", "historical_run_id": "incomplete"},
                _Context(),
            )

    def test_step_functions_wrapper_preserves_user_processing_lineage(self) -> None:
        input_ = handler._resolve_bronze_input(
            {
                "input": {
                    "target_date": "2026-09-05",
                    "processing_run_id": "historical-smoke-20260905",
                },
                "execution_id": "states-execution-id",
            },
            _Context(),
        )
        self.assertEqual(input_.processing_run_id, "historical-smoke-20260905")


class CanonicalMappingTests(unittest.TestCase):
    def test_receipt_has_dual_fact_mapping_and_preserves_sequence(self) -> None:
        rows = {name: [] for name in handler.FACT_SCHEMAS}
        record = {
            "event_id": "evt-receipt",
            "source": "historical-generator",
            "run_id": "20260801-34",
            "schema_version": "1.0",
            "occurred_at": "2026-08-01T12:00:00+09:00",
            "ingested_at": "2026-09-04T08:05:49Z",
            "data": {
                "purchase_order_id": "po-1",
                "store_id": "STORE-001",
                "supplier_id": "SUP-001",
                "ingredient_id": "ING-001",
                "received_quantity": "50",
                "remaining_quantity": "71",
                "unit": "g",
                "inventory_sequence": 42,
                "purchase_order_sequence": 2,
            },
        }

        handler._map_record(
            "inventory_received",
            record,
            "historical-smoke-01",
            datetime(2026, 9, 5, tzinfo=timezone.utc),
            rows,
        )

        self.assertEqual(len(rows["fact_receipt"]), 1)
        self.assertEqual(len(rows["fact_inventory_movement"]), 1)
        movement = rows["fact_inventory_movement"][0]
        self.assertEqual(movement["movement_type"], "RECEIPT")
        self.assertEqual(movement["quantity_delta"], Decimal(50))
        self.assertEqual(movement["inventory_sequence"], 42)
        self.assertEqual(rows["fact_receipt"][0]["purchase_order_sequence"], 2)



class HandlerOpsLoggingTests(unittest.TestCase):
    """TRE-32: handler() must log exactly one ops_processing_run row per
    invocation regardless of success/failure, and must never let a logging
    failure mask the real result. See ops_log.py's module docstring for why
    this matters (a crash that skips logging defeats the point of the log)."""

    def setUp(self) -> None:
        self.original_log = handler.ops_log.log_processing_run_event
        self.original_daily = handler._run_daily_batch
        self.original_rebuild = handler._handle_rebuild
        self.logged: list[tuple[str, dict]] = []
        handler.ops_log.log_processing_run_event = (
            lambda bucket, **kwargs: self.logged.append((bucket, kwargs))
        )

    def tearDown(self) -> None:
        handler.ops_log.log_processing_run_event = self.original_log
        handler._run_daily_batch = self.original_daily
        handler._handle_rebuild = self.original_rebuild

    def test_daily_success_logs_succeeded_with_result_fields(self) -> None:
        handler._run_daily_batch = lambda event, context: {
            "input_mode": "realtime_date",
            "target_date": "2026-09-06",
            "historical_run_id": None,
            "processing_run_id": "run-xyz",
            "read_counts": {"order_created": 2},
            "written": {"fact_order": {"rows_inserted": 2}},
        }

        result = handler.handler({"target_date": "2026-09-06"}, _Context())

        self.assertEqual(result["processing_run_id"], "run-xyz")
        self.assertEqual(len(self.logged), 1)
        bucket, kwargs = self.logged[0]
        self.assertEqual(kwargs["phase"], "daily")
        self.assertEqual(kwargs["status"], "SUCCEEDED")
        self.assertEqual(kwargs["processing_run_id"], "run-xyz")
        self.assertEqual(kwargs["request_id"], "lambda-request-id")
        self.assertEqual(kwargs["counts"]["read_counts"], {"order_created": 2})

    def test_daily_failure_still_logs_failed_and_reraises(self) -> None:
        def _boom(event, context):
            raise ValueError("glue metadata pointer is gone")

        handler._run_daily_batch = _boom

        with self.assertRaisesRegex(ValueError, "glue metadata pointer"):
            handler.handler({"processing_run_id": "run-boom"}, _Context())

        self.assertEqual(len(self.logged), 1)
        _, kwargs = self.logged[0]
        self.assertEqual(kwargs["phase"], "daily")
        self.assertEqual(kwargs["status"], "FAILED")
        self.assertEqual(kwargs["processing_run_id"], "run-boom")
        self.assertIn("glue metadata pointer", kwargs["error"])

    def test_rebuild_phase_routes_and_logs_with_phase_name(self) -> None:
        def _fake_rebuild(event, context):
            self.assertEqual(event["operation"], "publish_fact_order")
            return {"processing_run_id": "rebuild-42", "status": "PUBLISHING"}

        handler._handle_rebuild = _fake_rebuild

        result = handler.handler(
            {"operation": "publish_fact_order", "request": {"processing_run_id": "rebuild-42"}},
            _Context(),
        )

        self.assertEqual(result["status"], "PUBLISHING")
        self.assertEqual(len(self.logged), 1)
        _, kwargs = self.logged[0]
        self.assertEqual(kwargs["phase"], "publish_fact_order")
        self.assertEqual(kwargs["status"], "SUCCEEDED")
        self.assertEqual(kwargs["processing_run_id"], "rebuild-42")

    def test_malformed_event_still_logs_via_request_id_fallback(self) -> None:
        def _boom(event, context):
            raise TypeError("bad input")

        handler._run_daily_batch = _boom

        with self.assertRaises(TypeError):
            handler.handler("not-even-a-dict", _Context())

        self.assertEqual(len(self.logged), 1)
        _, kwargs = self.logged[0]
        # No processing_run_id could be recovered from a non-dict event, so
        # this must fall back to the Lambda request id rather than crashing
        # ops logging itself and losing the failure record entirely.
        self.assertEqual(kwargs["processing_run_id"], "lambda-request-id")
        self.assertEqual(kwargs["status"], "FAILED")


if __name__ == "__main__":
    unittest.main(verbosity=2)
