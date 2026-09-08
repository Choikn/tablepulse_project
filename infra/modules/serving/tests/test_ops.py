from __future__ import annotations

from serving import ops

RUN = "recon-20260907T1145-d2f2"

ANOMALY = {
    "run_id": RUN,
    "detected_at": "2026-09-07T11:57:00+00:00",
    "store_id": "STORE-001",
    "ingredient_id": "ING-002",
    "window_start": "2026-09-07T11:45:00+00:00",
    "anomaly_type": "TRANSPORT_MISMATCH",
    "reasons": ["bronze_raw != flink_raw"],
    "observed": {"bronze_raw_record_count": 100, "flink_raw_source_count": 95},
    "expected": {"transport": "bronze_raw == flink_raw", "gaps": 0},
    "safe_cutoff_hint": None,
    "escalate": True,
}

SETTLEMENT = {
    "run_id": RUN,
    "emitted_at": "2026-09-07T11:58:10+00:00",
    "store_id": "STORE-001",
    "ingredient_id": "ING-002",
    "prev_settled_sequence": 2100,
    "prev_settlement_version": 1,
    "settled_sequence": 2130,
    "settled_quantity": "18000",
    "settlement_version": 2,
    "settled_at": "2026-09-07T11:58:10+00:00",
    "source_event_ids": ["e1", "e2"],
    "conflict": False,
}

VERIFY = {
    "run_id": RUN,
    "phase": "verify",
    "checked_at": "2026-09-07T12:00:45+00:00",
    "status": "PASS",
    "store_id": "STORE-001",
    "ingredient_id": "ING-002",
    "expected_settled_sequence": 2130,
    "expected_settlement_version": 2,
    "observed_settled_sequence": 2130,
    "observed_settlement_version": 2,
    "resolved": True,
}

DETECT = {
    "run_id": RUN,
    "phase": "detect",
    "window_start": "2026-09-07T11:45:00+00:00",
    "window_end": "2026-09-07T11:50:00+00:00",
    "checked_at": "2026-09-07T11:57:00+00:00",
    "status": "FAIL",
    "keys": [
        {
            "store_id": "STORE-001",
            "ingredient_id": "ING-002",
            "transport_ok": False,
            "accounting_ok": True,
            "sequence_ok": True,
        }
    ],
}


def test_parse_jsonl_skips_blank_and_bad_lines() -> None:
    text = '{"a":1}\n\n  \nnot json\n{"b":2}\n'
    assert ops.parse_jsonl(text) == [{"a": 1}, {"b": 2}]


def test_settlement_timeline_status_applied() -> None:
    rows = ops.build_settlement_timeline([SETTLEMENT], [VERIFY], [ANOMALY])
    assert len(rows) == 1
    r = rows[0]
    assert r["status"] == "APPLIED"
    assert r["settled_sequence"] == 2130
    assert r["settled_quantity"] == "18000"
    assert r["verify"]["resolved"] is True


def test_settlement_timeline_pending_when_no_verify() -> None:
    rows = ops.build_settlement_timeline([SETTLEMENT], [], [])
    assert rows[0]["status"] == "PENDING"


def test_settlement_timeline_gap_when_no_settlement() -> None:
    gap_anom = {**ANOMALY, "anomaly_type": "UNRESOLVED_GAP"}
    rows = ops.build_settlement_timeline([], [], [gap_anom])
    assert len(rows) == 1
    assert rows[0]["status"] == "GAP"


def test_anomaly_recovery_three_steps() -> None:
    recs = ops.build_anomaly_recoveries([ANOMALY], [SETTLEMENT], [VERIFY])
    assert len(recs) == 1
    rec = recs[0]
    assert rec["anomaly_type"] == "TRANSPORT_MISMATCH"
    assert rec["step1_detect"]["observed"]["bronze_raw_record_count"] == 100
    assert rec["step2_compute_correction"]["safe_contiguous_cutoff"] == 2130
    assert rec["step2_compute_correction"]["source"] == "athena:bronze_events"
    assert rec["step3_apply"]["resolved"] is True
    assert rec["outcome"] == "resolved"
    assert rec["escalate"] is False


def test_batch_summary_groups_silver_and_gold_by_execution() -> None:
    rows = [
        {
            "processing_run_id": "silver-1",
            "execution_id": "exec-1",
            "phase": "silver",
            "status": "SUCCEEDED",
            "target_date": "2026-09-08",
            "started_at": "2026-09-08T06:00:00Z",
            "finished_at": "2026-09-08T06:02:00Z",
            "counts": '{"written": 10}',
        },
        {
            "processing_run_id": "gold-1",
            "execution_id": "exec-1",
            "phase": "gold",
            "status": "SUCCEEDED",
            "target_date": "2026-09-08",
            "started_at": "2026-09-08T06:02:00Z",
            "finished_at": "2026-09-08T06:04:00Z",
            "counts": '{"datasets": 7}',
        },
    ]

    summary = ops.summarize_batch_runs(rows)

    assert summary["status"] == "healthy"
    assert summary["last_execution"]["execution_id"] == "exec-1"
    assert summary["last_execution"]["status"] == "SUCCEEDED"
    assert len(summary["last_execution"]["phases"]) == 2
    assert summary["last_execution"]["processing_run_ids"] == ["silver-1", "gold-1"]


def test_anomaly_recovery_unresolved_gap_stops_at_step1() -> None:
    gap_anom = {**ANOMALY, "anomaly_type": "UNRESOLVED_GAP"}
    recs = ops.build_anomaly_recoveries([gap_anom], [], [])
    assert recs[0]["step2_compute_correction"] is None
    assert recs[0]["outcome"] == "unresolved_gap"


def test_stale_gap_is_resolved_by_existing_settlement() -> None:
    gap_anom = {
        **ANOMALY,
        "anomaly_type": "UNRESOLVED_GAP",
        "observed": None,
        "expected": None,
    }
    detect = {
        **DETECT,
        "run_id": RUN,
        "keys": [
            {
                "store_id": "STORE-001",
                "ingredient_id": "ING-002",
                "bronze_max_sequence": 2130,
                "bronze_raw_record_count": 100,
                "flink_raw_source_count": 95,
                "flink_accounted_count": 95,
            }
        ],
    }
    later_settlement = {
        **SETTLEMENT,
        "run_id": "recon-later",
        "settled_sequence": 2130,
        "settled_quantity": "18000",
    }

    timeline = ops.build_settlement_timeline(
        [later_settlement], [detect], [gap_anom]
    )
    resolved_gap = next(row for row in timeline if row["run_id"] == RUN)
    assert resolved_gap["status"] == "RESOLVED"
    assert resolved_gap["settled_sequence"] == 2130
    assert resolved_gap["resolution"] == "later_settlement"

    recoveries = ops.build_anomaly_recoveries(
        [gap_anom], [later_settlement], [detect]
    )
    assert recoveries[0]["step1_detect"]["observed"]["bronze_raw_record_count"] == 100
    assert recoveries[0]["step2_compute_correction"]["source"] == "later_settlement"
    assert recoveries[0]["step2_compute_correction"]["safe_contiguous_cutoff"] == 2130
    assert recoveries[0]["step3_apply"]["resolved"] is True
    assert recoveries[0]["step3_apply"]["resolution"] == "later_settlement"
    assert recoveries[0]["escalate"] is False
    assert recoveries[0]["outcome"] == "resolved_by_later_settlement"
    assert recoveries[0]["superseding_settlement"]["run_id"] == "recon-later"


def test_manual_runs_hidden_by_default() -> None:
    manual_anom = {**ANOMALY, "run_id": "manual-002", "anomaly_type": "UNRESOLVED_GAP"}
    manual_settle = {**SETTLEMENT, "run_id": "manual-003"}
    assert ops.build_anomaly_recoveries([manual_anom], [manual_settle], []) == []
    assert ops.build_settlement_timeline([manual_settle], [], [manual_anom]) == []
    # 명시적으로 요청하면 보임
    assert len(ops.build_anomaly_recoveries([manual_anom], [], [], include_test_runs=True)) == 1


def test_real_run_still_shown_alongside_manual() -> None:
    manual_anom = {**ANOMALY, "run_id": "manual-002"}
    recs = ops.build_anomaly_recoveries([manual_anom, ANOMALY], [SETTLEMENT], [VERIFY])
    assert [r["run_id"] for r in recs] == [RUN]


def test_summarize_reconciliation() -> None:
    passing = {**DETECT, "status": "PASS", "keys": [], "checked_at": "2026-09-07T12:05:00+00:00"}
    out = ops.summarize_reconciliation([DETECT, passing])
    assert out["latest_status"] == "PASS"  # checked_at 최신
    assert out["recent"] == {"PASS": 1, "FAIL": 1}
    # 최신이 PASS라 failed_keys 없음
    assert out["latest_failed_keys"] == []
