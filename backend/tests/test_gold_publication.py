import pytest
from backend.app.gold_publication import (
    GoldCandidate,
    GoldPublicationPlan,
    candidate_location,
)


def plan(*candidates: GoldCandidate) -> GoldPublicationPlan:
    return GoldPublicationPlan("run-1", "ref-1", tuple(candidates))


def test_validated_candidates_are_publishable() -> None:
    assert plan(GoldCandidate("fact_order", "s3://candidate", 1, True)).publishable()


def test_failed_validation_blocks_publish() -> None:
    candidate = GoldCandidate("fact_order", "s3://candidate", 0, True)
    assert not plan(candidate).publishable()
    with pytest.raises(ValueError, match="validation failed"):
        plan(candidate).validate()


def test_empty_window_does_not_publish() -> None:
    assert not plan().publishable()


def test_duplicate_dataset_is_rejected() -> None:
    candidates = (
        GoldCandidate("fact_order", "a", 1, True),
        GoldCandidate("fact_order", "b", 1, True),
    )
    with pytest.raises(ValueError, match="duplicate"):
        GoldPublicationPlan("run", "ref", candidates).validate()


def test_candidate_location_is_run_scoped() -> None:
    assert (
        candidate_location("lake", "store_menu_sales_baseline", "run-1")
        == "s3://lake/gold/store_menu_sales_baseline/runs/run-1/"
    )
