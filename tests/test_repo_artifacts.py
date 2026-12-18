"""Integration validation against actual repository PBIR reports and TMDL models."""

from __future__ import annotations

from pathlib import Path

from sales_analytics.pbip_validator import (
    validate_report,
    validate_semantic_model,
    validate_visual_bindings,
)

REPO_ROOT = Path(__file__).resolve().parent.parent


def test_sales_records_model_and_dashboard_are_valid() -> None:
    model_dir = REPO_ROOT / "Sales Records Model.SemanticModel"
    report_dir = REPO_ROOT / "Global Sales Performance Dashboard.Report"

    assert validate_semantic_model(model_dir) == []
    assert (
        validate_report(
            report_dir, expected_pages=["Executive Overview", "Time Intelligence & Matrix"]
        )
        == []
    )
    assert validate_visual_bindings(report_dir, model_dir) == []


def test_semantic_model_health_and_report_are_valid() -> None:
    model_dir = REPO_ROOT / "Semantic Model Health.SemanticModel"
    report_dir = REPO_ROOT / "Semantic Model Health Report.Report"

    assert validate_semantic_model(model_dir) == []
    assert validate_report(report_dir, expected_pages=["KPI Overview", "Model Inventory"]) == []
    assert validate_visual_bindings(report_dir, model_dir) == []
