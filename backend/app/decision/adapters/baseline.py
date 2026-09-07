"""Authoritative Gold current pointer and Athena point-query adapter."""

from __future__ import annotations

import json
import re
import time
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from uuid import uuid4

from backend.app import ops_log
from backend.app.gold_publication import validate_current_pointer
from backend.app.gold_runner import candidate_table_name

from ..models import BaselineCandidate, BaselineSource
from ..ports import StoreDecisionProfile

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class BaselineAdapterError(RuntimeError):
    pass


class AthenaPointQuery:
    def __init__(
        self,
        client,
        *,
        database: str,
        workgroup: str,
        output_location: str | None = None,
    ) -> None:
        if not _IDENTIFIER.fullmatch(database):
            raise ValueError("invalid Athena database identifier")
        self._client = client
        self.database = database
        self._workgroup = workgroup
        self._output_location = output_location

    def query(self, sql: str) -> list[dict[str, str | None]]:
        request = {
            "QueryString": sql,
            "QueryExecutionContext": {"Database": self.database},
            "WorkGroup": self._workgroup,
        }
        if self._output_location:
            request["ResultConfiguration"] = {
                "OutputLocation": self._output_location,
            }
        query_id = self._client.start_query_execution(
            **request,
        )["QueryExecutionId"]
        while True:
            execution = self._client.get_query_execution(QueryExecutionId=query_id)[
                "QueryExecution"
            ]
            state = execution["Status"]["State"]
            if state == "SUCCEEDED":
                break
            if state in {"FAILED", "CANCELLED"}:
                raise BaselineAdapterError(
                    execution["Status"].get("StateChangeReason", state)
                )
            time.sleep(0.25)
        result = self._client.get_query_results(QueryExecutionId=query_id)["ResultSet"]
        rows = result.get("Rows", [])
        if not rows:
            return []
        columns = [item["VarCharValue"] for item in rows[0]["Data"]]
        return [
            {
                name: data.get("VarCharValue")
                for name, data in zip(columns, row.get("Data", []), strict=False)
            }
            for row in rows[1:]
        ]


class AthenaGoldBaselineReader:
    def __init__(self, s3_client, query: AthenaPointQuery, *, bucket: str) -> None:
        self._s3 = s3_client
        self._query = query
        self._bucket = bucket
        # TRE-32: last Gold run_id this (long-lived, per-process) reader has
        # already logged as being served -- see _log_serving_run_if_changed.
        self._last_logged_run_id: str | None = None

    def read_baselines(
        self,
        profile: StoreDecisionProfile,
        ingredient_id: str,
        *,
        day_of_week: int,
        hour_of_day: int,
    ) -> dict[BaselineSource, BaselineCandidate]:
        if not 1 <= day_of_week <= 7 or not 0 <= hour_of_day <= 23:
            raise ValueError("invalid baseline time grain")
        pointer = self._read_current()
        run_id = str(pointer["processing_run_id"])
        self._log_serving_run_if_changed(run_id, pointer)
        lookups = (
            (
                BaselineSource.STORE,
                "store_ingredient_consumption_baseline",
                {"store_id": profile.store_id},
            ),
            (
                BaselineSource.AREA,
                "area_ingredient_consumption_baseline",
                {"area_id": profile.area_id},
            ),
            (
                BaselineSource.COHORT,
                "cohort_ingredient_consumption_baseline",
                {
                    "commercial_type": profile.commercial_type,
                    "store_size_bucket": profile.store_size_bucket,
                    "seat_count_bucket": profile.seat_count_bucket,
                },
            ),
        )
        candidates: dict[BaselineSource, BaselineCandidate] = {}
        for source, dataset, grain in lookups:
            location = pointer["datasets"].get(dataset)
            if not location:
                raise BaselineAdapterError(
                    f"current pointer missing dataset: {dataset}"
                )
            expected = f"s3://{self._bucket}/gold/{dataset}/runs/{run_id}/"
            if location != expected:
                raise BaselineAdapterError(f"dataset location/run mismatch: {dataset}")
            conditions = grain | {
                "ingredient_id": ingredient_id,
                "day_of_week": day_of_week,
                "hour_of_day": hour_of_day,
            }
            where = " AND ".join(
                f"{key} = {_literal(value)}" for key, value in conditions.items()
            )
            table = candidate_table_name(dataset, run_id)
            rows = self._query.query(
                "SELECT baseline_rate, baseline_sample_days, "
                "baseline_observation_count, baseline_updated_at, processing_run_id "
                f"FROM {self._query.database}.{table} WHERE {where} LIMIT 2"
            )
            if not rows:
                continue
            if len(rows) != 1:
                raise BaselineAdapterError(f"duplicate baseline grain: {dataset}")
            row = rows[0]
            if row.get("processing_run_id") != run_id:
                raise BaselineAdapterError(f"processing_run_id mismatch: {dataset}")
            candidates[source] = _candidate(source, row)
        return candidates

    def _log_serving_run_if_changed(
        self, run_id: str, pointer: dict[str, object]
    ) -> None:
        """TRE-32: trace which Gold run this (long-lived) reader is serving.

        Logs to ops_processing_run only when `run_id` changes from the last
        one this process served -- Gold publishes ~twice a day, so most
        requests are a no-op here. This keeps Bronze -> Silver -> Gold ->
        Serving from dead-ending at Gold (the earlier stages are already
        traced). Never raises: ops_log.log_processing_run_event swallows its
        own errors, so a serving-trace failure can't break a real request.
        """
        if run_id == self._last_logged_run_id:
            return
        previous_run_id = self._last_logged_run_id
        self._last_logged_run_id = run_id
        ops_log.log_processing_run_event(
            self._bucket,
            processing_run_id=run_id,
            phase="serving",
            status="SUCCEEDED",
            started_at=ops_log.utc_now_text(),
            request_id=str(uuid4()),
            counts={
                "previous_run_id": previous_run_id,
                "datasets": pointer.get("datasets"),
            },
        )

    def _read_current(self) -> dict[str, object]:
        try:
            body = self._s3.get_object(Bucket=self._bucket, Key="gold/current.json")[
                "Body"
            ].read()
        except Exception as error:
            raise BaselineAdapterError("Gold current pointer is unavailable") from error
        try:
            pointer = json.loads(body)
            validate_current_pointer(pointer)
        except (json.JSONDecodeError, ValueError, TypeError) as error:
            raise BaselineAdapterError("Gold current pointer is malformed") from error
        return pointer


def _literal(value: object) -> str:
    if isinstance(value, int):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def _candidate(source: BaselineSource, row: dict[str, str | None]) -> BaselineCandidate:
    try:
        rate = Decimal(str(row["baseline_rate"]))
        sample_days = int(str(row["baseline_sample_days"]))
        observations = int(str(row["baseline_observation_count"]))
    except (InvalidOperation, ValueError, TypeError, KeyError) as error:
        raise BaselineAdapterError("malformed baseline metric") from error
    if sample_days <= 0 or observations <= 0:
        raise BaselineAdapterError("invalid baseline candidate")
    updated = row.get("baseline_updated_at")
    updated_at = None
    if updated:
        try:
            updated_at = datetime.fromisoformat(updated.replace(" ", "T"))
        except ValueError as error:
            raise BaselineAdapterError("malformed baseline_updated_at") from error
        if updated_at.tzinfo is None:
            updated_at = updated_at.replace(tzinfo=UTC)
    try:
        return BaselineCandidate(
            baseline_source=source,
            baseline_rate=rate,
            baseline_sample_days=sample_days,
            baseline_observation_count=observations,
            baseline_updated_at=updated_at,
        )
    except ValueError as error:
        raise BaselineAdapterError("invalid baseline candidate") from error
