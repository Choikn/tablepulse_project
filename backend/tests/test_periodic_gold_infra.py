from pathlib import Path


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def test_scheduled_workflow_runs_silver_then_gold() -> None:
    source = (_repo_root() / "infra/modules/batch/main.tf").read_text(encoding="utf-8")

    assert 'Next = "PeriodicGold"' in source
    assert "Resource = var.periodic_gold_lambda_arn" in source
    assert "history_window_days = 84" in source
    assert source.count('resource "aws_scheduler_schedule"') == 1


def test_state_machine_iam_is_scoped_to_both_lambdas() -> None:
    source = (_repo_root() / "infra/modules/batch/main.tf").read_text(encoding="utf-8")

    assert "var.silver_etl_lambda_arn," in source
    assert "var.periodic_gold_lambda_arn," in source
    assert 'Resource = "*"' not in source
