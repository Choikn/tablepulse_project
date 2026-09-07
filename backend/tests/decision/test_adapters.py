from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from io import BytesIO
from pathlib import Path

import pytest
from backend.app.db_models import (
    AreaRecord,
    IngredientRecord,
    InventoryPolicyRecord,
    MenuRecord,
    PurchaseOrderRecord,
    RecipeRecord,
    StoreRecord,
    SupplierRecord,
)
from backend.app.decision.adapters.baseline import (
    AthenaGoldBaselineReader,
    AthenaPointQuery,
    BaselineAdapterError,
)
from backend.app.decision.adapters.operational import (
    PostgresDecisionReferenceReader,
)
from backend.app.decision.adapters.realtime import (
    DynamoDBRealtimePrimitiveReader,
    RealtimeAdapterError,
)
from backend.app.decision.models import (
    BaselineSource,
    DataQualityStatus,
    DecisionConfig,
)
from backend.app.decision.ports import StoreDecisionProfile
from backend.app.decision.service import DecisionService
from backend.app.gold_runner import PeriodicGoldRun, current_pointer
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

AS_OF = datetime(2026, 9, 6, 12, tzinfo=UTC)


def _ddb_item(**overrides):
    values = {
        "dataset": {"S": "inventory_realtime_state"},
        "store_id": {"S": "store-1"},
        "ingredient_id": {"S": "ingredient-1"},
        "current_quantity_projection": {"N": "100"},
        "recent_consumption_quantity_1h": {"N": "12.5"},
        "last_receipt_at": {"S": "2026-09-06T10:00:00+00:00"},
        "last_applied_sequence": {"N": "42"},
        "provisional_updated_at": {"S": "2026-09-06T11:55:00+00:00"},
    }
    values.update(overrides)
    return values


class DDB:
    def __init__(self, item):
        self.item = item

    def get_item(self, **kwargs):
        return {} if self.item is None else {"Item": self.item}


def test_realtime_adapter_normalizes_quantity_to_hourly_rate() -> None:
    primitive = DynamoDBRealtimePrimitiveReader(
        DDB(_ddb_item()), "realtime", as_of=AS_OF
    ).read_realtime("store-1", "ingredient-1")
    assert primitive is not None
    assert primitive.current_quantity_projection == Decimal("100")
    assert primitive.recent_consumption_rate_per_hour == Decimal("12.5")
    assert primitive.last_applied_sequence == 42
    assert primitive.data_quality_status is DataQualityStatus.OK


def test_realtime_adapter_missing_item() -> None:
    assert (
        DynamoDBRealtimePrimitiveReader(
            DDB(None), "realtime", as_of=AS_OF
        ).read_realtime("store-1", "ingredient-1")
        is None
    )


def test_realtime_adapter_marks_stale_and_preserves_explicit_quality() -> None:
    stale = DynamoDBRealtimePrimitiveReader(
        DDB(_ddb_item(provisional_updated_at={"S": "2026-09-06T10:00:00+00:00"})),
        "realtime",
        as_of=AS_OF,
        stale_after=timedelta(minutes=15),
    ).read_realtime("store-1", "ingredient-1")
    degraded = DynamoDBRealtimePrimitiveReader(
        DDB(_ddb_item(data_quality_status={"S": "DEGRADED"})),
        "realtime",
        as_of=AS_OF,
    ).read_realtime("store-1", "ingredient-1")
    assert stale is not None and stale.data_quality_status is DataQualityStatus.STALE
    assert degraded is not None
    assert degraded.data_quality_status is DataQualityStatus.DEGRADED


def test_realtime_adapter_marks_negative_consumption_invalid() -> None:
    primitive = DynamoDBRealtimePrimitiveReader(
        DDB(_ddb_item(recent_consumption_quantity_1h={"N": "-1"})),
        "realtime",
        as_of=AS_OF,
    ).read_realtime("store-1", "ingredient-1")
    assert primitive is not None
    assert primitive.recent_consumption_rate_per_hour is None
    assert primitive.data_quality_status is DataQualityStatus.INVALID


def test_realtime_adapter_rejects_unknown_quality() -> None:
    with pytest.raises(RealtimeAdapterError, match="unknown data_quality_status"):
        DynamoDBRealtimePrimitiveReader(
            DDB(_ddb_item(data_quality_status={"S": "BROKEN"})),
            "realtime",
            as_of=AS_OF,
        ).read_realtime("store-1", "ingredient-1")


@pytest.mark.parametrize(
    "item",
    [
        _ddb_item(provisional_updated_at={"S": "bad"}),
        _ddb_item(current_quantity_projection={"S": "not-number"}),
        _ddb_item(store_id={"S": "other"}),
        {key: value for key, value in _ddb_item().items() if key != "store_id"},
    ],
)
def test_realtime_adapter_rejects_malformed_required_data(item) -> None:
    with pytest.raises(RealtimeAdapterError):
        DynamoDBRealtimePrimitiveReader(
            DDB(item), "realtime", as_of=AS_OF
        ).read_realtime("store-1", "ingredient-1")


class S3:
    def __init__(self, pointer=None):
        self.pointer = pointer

    def get_object(self, **kwargs):
        if self.pointer is None:
            raise KeyError("missing")
        return {"Body": BytesIO(json.dumps(self.pointer).encode())}


class Query:
    database = "tablepulse_dev_lake"

    def __init__(self, rows_by_level):
        self.rows_by_level = rows_by_level

    def query(self, sql):
        if "store_ingredient" in sql:
            return self.rows_by_level.get("store", [])
        if "area_ingredient" in sql:
            return self.rows_by_level.get("area", [])
        return self.rows_by_level.get("cohort", [])


class AthenaClient:
    def __init__(self):
        self.requests = []

    def start_query_execution(self, **kwargs):
        self.requests.append(kwargs)
        return {"QueryExecutionId": "q-1"}

    def get_query_execution(self, **kwargs):
        return {"QueryExecution": {"Status": {"State": "SUCCEEDED"}}}

    def get_query_results(self, **kwargs):
        return {"ResultSet": {"Rows": []}}


def test_athena_query_pins_result_location_when_configured() -> None:
    client = AthenaClient()
    AthenaPointQuery(
        client,
        database="tablepulse_dev_lake",
        workgroup="tablepulse-dev-batch",
        output_location="s3://tablepulse-lake/system/athena-query-results/",
    ).query("SELECT 1")
    assert client.requests[0]["ResultConfiguration"] == {
        "OutputLocation": "s3://tablepulse-lake/system/athena-query-results/"
    }


def _pointer(run_id: str = "run-1"):
    return current_pointer(
        "lake",
        PeriodicGoldRun(run_id, "ref-1", datetime(2026, 9, 6, tzinfo=UTC)),
    )


def _baseline_row(run_id="run-1"):
    return {
        "baseline_rate": "5.5",
        "baseline_sample_days": "14",
        "baseline_observation_count": "22",
        "baseline_updated_at": "2026-09-06 01:00:00",
        "processing_run_id": run_id,
    }


PROFILE = StoreDecisionProfile("store-1", "area-1", "office", "medium", "21_40")


@pytest.fixture(autouse=True)
def _serving_trace_log(monkeypatch):
    """Stub out the TRE-32 serving-trace write every AthenaGoldBaselineReader
    now performs inside read_baselines() on a run_id change.

    ops_log.log_processing_run_event targets a real boto3 S3 client -- a
    separate thing from the fake `S3` reader stub used throughout this file
    for `_read_current()` -- so leaving it unpatched would mean every test
    in this module attempts a real network call to AWS on its first (and
    each run_id-changing) read_baselines() call. It never raises on
    failure (see backend/app/ops_log.py), so tests wouldn't fail outright,
    but they would hang on a doomed connection attempt instead of running
    fast and offline like the rest of this suite. Recording calls here
    also lets the dedup-behavior tests below assert on what was (and
    wasn't) logged.
    """
    calls: list[dict[str, object]] = []

    def _fake_log(*_args, **kwargs):
        calls.append(kwargs)

    monkeypatch.setattr(
        "backend.app.decision.adapters.baseline.ops_log.log_processing_run_event",
        _fake_log,
    )
    return calls


def test_baseline_adapter_reads_all_candidates_from_one_pointer() -> None:
    reader = AthenaGoldBaselineReader(
        S3(_pointer()),
        Query({level: [_baseline_row()] for level in ("store", "area", "cohort")}),
        bucket="lake",
    )
    candidates = reader.read_baselines(
        PROFILE, "ingredient-1", day_of_week=1, hour_of_day=12
    )
    assert set(candidates) == {
        BaselineSource.STORE,
        BaselineSource.AREA,
        BaselineSource.COHORT,
    }
    assert candidates[BaselineSource.STORE].baseline_sample_days == 14
    assert candidates[BaselineSource.STORE].baseline_observation_count == 22
    assert candidates[BaselineSource.STORE].baseline_updated_at is not None


@pytest.mark.parametrize("missing", ["store", "area", "cohort"])
def test_baseline_grain_miss_only_omits_that_candidate(missing: str) -> None:
    rows = {level: [_baseline_row()] for level in ("store", "area", "cohort")}
    rows[missing] = []
    candidates = AthenaGoldBaselineReader(
        S3(_pointer()), Query(rows), bucket="lake"
    ).read_baselines(PROFILE, "ingredient-1", day_of_week=1, hour_of_day=12)
    assert BaselineSource(missing.upper()) not in candidates
    assert len(candidates) == 2


@pytest.mark.parametrize(
    "s3,query",
    [
        (S3(None), Query({})),
        (S3({"bad": "pointer"}), Query({})),
        (S3(_pointer()), Query({"store": [_baseline_row(), _baseline_row()]})),
        (S3(_pointer()), Query({"store": [_baseline_row("wrong-run")]})),
    ],
)
def test_baseline_adapter_rejects_pointer_and_row_correctness_errors(s3, query) -> None:
    with pytest.raises(BaselineAdapterError):
        AthenaGoldBaselineReader(s3, query, bucket="lake").read_baselines(
            PROFILE, "ingredient-1", day_of_week=1, hour_of_day=12
        )


def test_baseline_adapter_rejects_location_and_metric_errors() -> None:
    bad_location = _pointer()
    bad_location["datasets"]["store_ingredient_consumption_baseline"] = (
        "s3://lake/gold/store_ingredient_consumption_baseline/runs/other/"
    )
    with pytest.raises(BaselineAdapterError, match="location/run mismatch"):
        AthenaGoldBaselineReader(
            S3(bad_location), Query({}), bucket="lake"
        ).read_baselines(PROFILE, "ingredient-1", day_of_week=1, hour_of_day=12)

    invalid_metric = _baseline_row()
    invalid_metric["baseline_sample_days"] = "0"
    with pytest.raises(BaselineAdapterError, match="invalid baseline candidate"):
        AthenaGoldBaselineReader(
            S3(_pointer()), Query({"store": [invalid_metric]}), bucket="lake"
        ).read_baselines(PROFILE, "ingredient-1", day_of_week=1, hour_of_day=12)

    malformed_time = _baseline_row()
    malformed_time["baseline_updated_at"] = "not-a-time"
    with pytest.raises(BaselineAdapterError, match="malformed baseline_updated_at"):
        AthenaGoldBaselineReader(
            S3(_pointer()), Query({"store": [malformed_time]}), bucket="lake"
        ).read_baselines(PROFILE, "ingredient-1", day_of_week=1, hour_of_day=12)


def test_baseline_reader_logs_serving_trace_on_first_call(_serving_trace_log) -> None:
    reader = AthenaGoldBaselineReader(
        S3(_pointer()), Query({"store": [_baseline_row()]}), bucket="lake"
    )
    reader.read_baselines(PROFILE, "ingredient-1", day_of_week=1, hour_of_day=12)
    assert len(_serving_trace_log) == 1
    logged = _serving_trace_log[0]
    assert logged["processing_run_id"] == "run-1"
    assert logged["phase"] == "serving"
    assert logged["status"] == "SUCCEEDED"
    assert logged["counts"]["previous_run_id"] is None
    assert logged["counts"]["datasets"] == _pointer()["datasets"]


def test_baseline_reader_does_not_log_duplicate_serving_trace_for_same_run(
    _serving_trace_log,
) -> None:
    reader = AthenaGoldBaselineReader(
        S3(_pointer()), Query({"store": [_baseline_row()]}), bucket="lake"
    )
    reader.read_baselines(PROFILE, "ingredient-1", day_of_week=1, hour_of_day=12)
    reader.read_baselines(PROFILE, "ingredient-1", day_of_week=2, hour_of_day=13)
    reader.read_baselines(PROFILE, "ingredient-1", day_of_week=3, hour_of_day=14)
    assert len(_serving_trace_log) == 1


def test_baseline_reader_logs_run_id_change_with_previous_run_id(
    _serving_trace_log,
) -> None:
    class SwitchableS3:
        def __init__(self, pointer):
            self.pointer = pointer

        def get_object(self, **kwargs):
            return {"Body": BytesIO(json.dumps(self.pointer).encode())}

    s3 = SwitchableS3(_pointer("run-1"))
    reader = AthenaGoldBaselineReader(
        s3, Query({"store": [_baseline_row("run-1")]}), bucket="lake"
    )
    reader.read_baselines(PROFILE, "ingredient-1", day_of_week=1, hour_of_day=12)

    s3.pointer = _pointer("run-2")
    reader._query = Query({"store": [_baseline_row("run-2")]})
    reader.read_baselines(PROFILE, "ingredient-1", day_of_week=1, hour_of_day=12)

    assert len(_serving_trace_log) == 2
    assert _serving_trace_log[0]["processing_run_id"] == "run-1"
    assert _serving_trace_log[0]["counts"]["previous_run_id"] is None
    assert _serving_trace_log[1]["processing_run_id"] == "run-2"
    assert _serving_trace_log[1]["counts"]["previous_run_id"] == "run-1"


def _operational_reader(*, purchase_order_status: str = "ORDERED"):
    engine = create_engine("sqlite+pysqlite:///:memory:")
    for table in (
        AreaRecord.__table__,
        StoreRecord.__table__,
        SupplierRecord.__table__,
        IngredientRecord.__table__,
        MenuRecord.__table__,
        RecipeRecord.__table__,
        InventoryPolicyRecord.__table__,
        PurchaseOrderRecord.__table__,
    ):
        table.create(engine)
    factory = sessionmaker(engine)
    with factory() as session:
        session.add(
            AreaRecord(
                area_id="area-1",
                region="Seoul",
                district="Gangnam",
                commercial_type="office",
                weekday_demand_index=1,
                weekend_demand_index=1,
                lunch_demand_index=1,
                dinner_demand_index=1,
            )
        )
        session.add(
            StoreRecord(
                store_id="store-1",
                name="Store",
                area_id="area-1",
                store_size="medium",
                seat_count=40,
                opened_at=datetime(2024, 1, 1).date(),
                is_active=True,
            )
        )
        session.add(
            SupplierRecord(supplier_id="supplier-1", name="Supplier", lead_time_days=2)
        )
        session.add(
            IngredientRecord(
                ingredient_id="ingredient-1",
                name="Rice",
                unit="g",
                supplier_id="supplier-1",
            )
        )
        session.add(
            InventoryPolicyRecord(
                store_id="store-1",
                ingredient_id="ingredient-1",
                reorder_point=10,
                target_quantity=100,
            )
        )
        session.add_all(
            [
                MenuRecord(menu_id="menu-b", name="B", category="food"),
                MenuRecord(menu_id="menu-a", name="A", category="food"),
            ]
        )
        session.add_all(
            [
                RecipeRecord(
                    menu_id="menu-b", ingredient_id="ingredient-1", quantity=1
                ),
                RecipeRecord(
                    menu_id="menu-a", ingredient_id="ingredient-1", quantity=1
                ),
            ]
        )
        session.add(
            PurchaseOrderRecord(
                purchase_order_id="po-current",
                store_id="store-1",
                supplier_id="supplier-1",
                ingredient_id="ingredient-1",
                ordered_quantity=30,
                unit="g",
                ordered_at=AS_OF,
                expected_at=AS_OF,
                run_id="run",
                status=purchase_order_status,
                received_at=(AS_OF if purchase_order_status == "RECEIVED" else None),
                version=1,
            )
        )
        session.commit()
    return PostgresDecisionReferenceReader(factory)


def test_operational_adapter_reads_profile_reference_and_menu_impact() -> None:
    reader = _operational_reader()
    profile = reader.read_store_profile("store-1")
    reference = reader.read_reference("store-1", "ingredient-1")
    assert profile == PROFILE
    assert reference.lead_time_hours == Decimal("48")
    assert reference.outstanding_incoming_quantity == Decimal("30")
    assert reader.affected_menu_ids("ingredient-1") == ("menu-a", "menu-b")
    assert reader.affected_menu_ids("missing") == ()


def test_operational_adapter_excludes_received_purchase_order() -> None:
    reference = _operational_reader(purchase_order_status="RECEIVED").read_reference(
        "store-1", "ingredient-1"
    )
    assert reference.outstanding_incoming_quantity == 0


def test_fake_adapter_inputs_drive_decision_core() -> None:
    primitive = DynamoDBRealtimePrimitiveReader(
        DDB(_ddb_item()), "realtime", as_of=AS_OF
    ).read_realtime("store-1", "ingredient-1")
    candidates = AthenaGoldBaselineReader(
        S3(_pointer()), Query({"store": [_baseline_row()]}), bucket="lake"
    ).read_baselines(PROFILE, "ingredient-1", day_of_week=1, hour_of_day=12)
    assert primitive is not None
    result = DecisionService(
        DecisionConfig(min_store_history_days=7, min_store_observations=10)
    ).decide(
        primitive,
        candidates,
        _operational_reader().read_reference("store-1", "ingredient-1"),
        as_of=AS_OF,
    )
    assert result.baseline_source is BaselineSource.STORE
    assert result.forecast_status == "OK"


def test_decision_core_has_no_storage_dependencies() -> None:
    decision_root = Path(__file__).resolve().parents[2] / "app" / "decision"
    forbidden = ("boto3", "sqlalchemy", "psycopg", "Athena", "DynamoDB", "S3 key")
    core_files = [
        path for path in decision_root.glob("*.py") if path.name not in {"ports.py"}
    ]
    for path in core_files:
        contents = path.read_text(encoding="utf-8")
        assert not any(token in contents for token in forbidden), path
