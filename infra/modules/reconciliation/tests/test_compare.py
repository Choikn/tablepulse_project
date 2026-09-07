from __future__ import annotations

from recon import compare
from recon.bronze_counts import BronzeCount
from recon.flink_meta import FlinkWindowRow

K = ("STORE-001", "ING-101")


def _bronze(raw: int, uniq: int | None = None, max_seq: int | None = None) -> BronzeCount:
    return BronzeCount("STORE-001", "ING-101", raw, uniq if uniq is not None else raw, max_seq)


def _flink(
    *,
    raw: int,
    accounted: int | None = None,
    gaps: int = 0,
    last_contig: int = 0,
    max_seen: int = 0,
) -> FlinkWindowRow:
    acc = accounted if accounted is not None else raw
    return FlinkWindowRow(
        store_id="STORE-001",
        ingredient_id="ING-101",
        raw_source_count=raw,
        accounted_count=acc,
        accepted_count=acc,
        duplicate_count=0,
        parse_reject_count=0,
        contract_reject_count=0,
        max_seen_sequence=max_seen,
        last_contiguous_sequence=last_contig,
        unresolved_gap_count=gaps,
    )


def test_pass_when_all_match() -> None:
    out = compare.evaluate(
        {K: _bronze(10, max_seq=110)},
        {K: _flink(raw=10, last_contig=110, max_seen=110)},
    )
    assert out.status == compare.PASS
    assert out.keys[0].failed is False


def test_empty_both_is_pass() -> None:
    assert compare.evaluate({}, {}).status == compare.PASS


def test_bronze_without_flink_is_inconclusive() -> None:
    out = compare.evaluate({K: _bronze(5)}, {})
    assert out.status == compare.INCONCLUSIVE


def test_transport_mismatch_fails() -> None:
    out = compare.evaluate({K: _bronze(10)}, {K: _flink(raw=8)})
    kr = out.keys[0]
    assert out.status == compare.FAIL
    assert kr.transport_ok is False
    assert any("transport_mismatch" in r for r in kr.reasons)


def test_accounting_mismatch_fails() -> None:
    out = compare.evaluate({K: _bronze(10)}, {K: _flink(raw=10, accounted=9)})
    kr = out.keys[0]
    assert out.status == compare.FAIL
    assert kr.accounting_ok is False


def test_unresolved_gap_fails_and_sets_cutoff_hint() -> None:
    out = compare.evaluate(
        {K: _bronze(10)},
        {K: _flink(raw=10, gaps=1, last_contig=104, max_seen=106)},
    )
    kr = out.keys[0]
    assert out.status == compare.FAIL
    assert kr.sequence_ok is False
    assert kr.safe_cutoff_hint == 104


def test_flink_key_missing_from_bronze_fails() -> None:
    out = compare.evaluate({}, {K: _flink(raw=3)})
    assert out.status == compare.FAIL
    assert "bronze_missing_key" in out.keys[0].reasons


def test_bronze_key_missing_from_flink_fails() -> None:
    out = compare.evaluate({K: _bronze(3)}, {("STORE-001", "ING-999"): _flink(raw=3)})
    statuses = {(k.store_id, k.ingredient_id): k for k in out.keys}
    assert out.status == compare.FAIL
    assert "flink_missing_key" in statuses[K].reasons
