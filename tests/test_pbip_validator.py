"""Positive and negative unit tests for PBIR/TMDL validation."""

from __future__ import annotations

import json
from pathlib import Path

from sales_analytics.pbip_validator import (
    validate_report,
    validate_semantic_model,
    validate_visual_bindings,
)


def _create_valid_model(base: Path) -> Path:
    model_dir = base / "Sample.SemanticModel"
    tables_dir = model_dir / "definition" / "tables"
    tables_dir.mkdir(parents=True)
    (model_dir / "definition.pbism").write_text('{"version": "4.2"}', encoding="utf-8")
    (model_dir / "definition" / "model.tmdl").write_text(
        "\n".join(
            [
                "model Model",
                "\tdiscourageImplicitMeasures",
                "",
                "annotation __PBI_TimeIntelligenceEnabled = 0",
                "",
                "ref table sales",
            ]
        ),
        encoding="utf-8",
    )
    (tables_dir / "sales.tmdl").write_text(
        "\n".join(
            [
                "table sales",
                "\tmeasure 'Total Revenue' = SUM('sales'[total_revenue])",
                "\t\tformatString: #,0.00",
                "\tcolumn total_revenue",
                "\t\tdataType: decimal",
                "\t\tformatString: #,0.00",
                "\tcolumn profit_margin_pct",
                "\t\tdataType: decimal",
                "\t\tformatString: 0.00%",
            ]
        ),
        encoding="utf-8",
    )
    return model_dir


def _create_valid_report(base: Path, model_dir: Path) -> Path:
    report_dir = base / "Sample.Report"
    visual_dir = report_dir / "definition" / "pages" / "page1" / "visuals" / "vis1"
    visual_dir.mkdir(parents=True)
    pbir_payload = {
        "version": "4.0",
        "datasetReference": {"byPath": {"path": f"../{model_dir.name}"}},
    }
    (report_dir / "definition.pbir").write_text(json.dumps(pbir_payload), encoding="utf-8")
    (report_dir / "definition" / "report.json").write_text("{}", encoding="utf-8")
    (report_dir / "definition" / "pages" / "pages.json").write_text(
        json.dumps({"pageOrder": ["page1"], "activePageName": "page1"}),
        encoding="utf-8",
    )
    page_payload = {
        "name": "page1",
        "displayName": "Executive Overview",
        "width": 1280,
        "height": 720,
    }
    (report_dir / "definition" / "pages" / "page1" / "page.json").write_text(
        json.dumps(page_payload),
        encoding="utf-8",
    )
    (visual_dir / "visual.json").write_text(
        json.dumps(
            {
                "position": {"x": 20, "y": 20, "width": 200, "height": 100, "z": 1000},
                "visual": {
                    "visualType": "cardVisual",
                    "query": {
                        "queryState": {
                            "Data": {
                                "projections": [
                                    {
                                        "field": {
                                            "Measure": {
                                                "Expression": {"SourceRef": {"Entity": "sales"}},
                                                "Property": "Total Revenue",
                                            }
                                        }
                                    }
                                ]
                            }
                        }
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    return report_dir


def test_validate_semantic_model_positive(tmp_path: Path) -> None:
    model_dir = _create_valid_model(tmp_path)
    assert validate_semantic_model(model_dir) == []


def test_validate_semantic_model_rejects_auto_time_and_currency_pct(tmp_path: Path) -> None:
    model_dir = _create_valid_model(tmp_path)
    (model_dir / "definition" / "model.tmdl").write_text(
        "model Model\n\nannotation __PBI_TimeIntelligenceEnabled = 1\n",
        encoding="utf-8",
    )
    (model_dir / "definition" / "tables" / "sales.tmdl").write_text(
        "table sales\n\tcolumn profit_margin_pct\n\t\tformatString: \\$#,0.00\n",
        encoding="utf-8",
    )
    errors = validate_semantic_model(model_dir)
    assert any("discourageImplicitMeasures" in err for err in errors)
    assert any("__PBI_TimeIntelligenceEnabled" in err for err in errors)
    assert any("currency formatString" in err for err in errors)


def test_validate_report_and_bindings_positive(tmp_path: Path) -> None:
    model_dir = _create_valid_model(tmp_path)
    report_dir = _create_valid_report(tmp_path, model_dir)
    assert validate_report(report_dir, expected_pages=["Executive Overview"]) == []
    assert validate_visual_bindings(report_dir, model_dir) == []


def test_validate_report_rejects_bad_bounds_and_unknown_measure(tmp_path: Path) -> None:
    model_dir = _create_valid_model(tmp_path)
    report_dir = _create_valid_report(tmp_path, model_dir)

    (report_dir / "definition" / "pages" / "pages.json").write_text(
        json.dumps({"pageOrder": ["page1"], "activePageName": "missing_page"}),
        encoding="utf-8",
    )
    visual_file = report_dir / "definition" / "pages" / "page1" / "visuals" / "vis1" / "visual.json"
    visual_payload = json.loads(visual_file.read_text(encoding="utf-8"))
    visual_payload["position"] = {"x": 1200, "y": 20, "width": 200, "height": 100, "z": -1}
    visual_payload["visual"]["query"]["queryState"]["Data"]["projections"][0]["field"]["Measure"][
        "Property"
    ] = "NonExistent Measure"
    visual_file.write_text(json.dumps(visual_payload), encoding="utf-8")

    report_errors = validate_report(report_dir)
    binding_errors = validate_visual_bindings(report_dir, model_dir)
    assert any("activePageName" in err for err in report_errors)
    assert any("exceeds page canvas" in err for err in report_errors)
    assert any("z-order" in err for err in report_errors)
    assert any("NonExistent Measure" in err for err in binding_errors)
