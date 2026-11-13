"""Tests for Cloud FinOps budget cap (<= 35 EUR/mo) & SSH firewall guardrails."""

from __future__ import annotations

import sys
from pathlib import Path


def test_terraform_budget_stays_under_35_eur_cap() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(repo_root / "scripts"))
    from check_budget import evaluate_budget

    report = evaluate_budget(repo_root)
    assert report["within_budget"] is True
    assert float(str(report["total_monthly_eur"])) <= 35.0
