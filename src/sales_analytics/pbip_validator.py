"""Structural and semantic validation for Power BI PBIR reports and TMDL models."""

from __future__ import annotations

import argparse
import json
import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class ModelIndex:
    """Parsed tables, columns, and measures from a TMDL SemanticModel."""

    tables: dict[str, set[str]]
    measures: dict[str, set[str]]


def _strip_quotes(name: str) -> str:
    value = name.strip()
    if len(value) >= 2 and value.startswith("'") and value.endswith("'"):
        return value[1:-1].replace("''", "'")
    return value


def parse_tmdl_tables(model_dir: Path) -> ModelIndex:
    """Parse table columns and measures from definition/tables/*.tmdl."""
    tables_dir = model_dir / "definition" / "tables"
    tables: dict[str, set[str]] = {}
    measures: dict[str, set[str]] = {}

    if not tables_dir.is_dir():
        return ModelIndex(tables=tables, measures=measures)

    for tmdl_path in sorted(tables_dir.glob("*.tmdl")):
        current_table: str | None = None
        for raw_line in tmdl_path.read_text(encoding="utf-8").splitlines():
            stripped = raw_line.strip()
            if not stripped:
                continue
            if not raw_line[0].isspace() and stripped.startswith("table "):
                current_table = _strip_quotes(stripped[len("table ") :])
                tables.setdefault(current_table, set())
                measures.setdefault(current_table, set())
            elif current_table is not None and stripped.startswith("column "):
                col_name = _strip_quotes(stripped[len("column ") :])
                tables[current_table].add(col_name)
            elif current_table is not None and stripped.startswith("measure "):
                measure_decl = stripped[len("measure ") :]
                measure_name = measure_decl.split("=", 1)[0]
                measures[current_table].add(_strip_quotes(measure_name))

    return ModelIndex(tables=tables, measures=measures)


def validate_semantic_model(
    model_dir: Path,
    *,
    require_discourage_implicit: bool = True,
    require_time_intel_disabled: bool = True,
    forbid_currency_on_pct_or_factor: bool = True,
) -> list[str]:
    """Validate TMDL semantic model hygiene and return a list of errors."""
    errors: list[str] = []
    pbism_path = model_dir / "definition.pbism"
    model_tmdl = model_dir / "definition" / "model.tmdl"
    tables_dir = model_dir / "definition" / "tables"

    if not pbism_path.is_file():
        errors.append(f"Missing definition.pbism in {model_dir}")
    else:
        try:
            json.loads(pbism_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            errors.append(f"Invalid JSON in {pbism_path}: {exc}")

    if not model_tmdl.is_file():
        errors.append(f"Missing definition/model.tmdl in {model_dir}")
        return errors

    model_text = model_tmdl.read_text(encoding="utf-8")
    if require_discourage_implicit and "discourageImplicitMeasures" not in model_text:
        errors.append(f"{model_tmdl}: missing discourageImplicitMeasures")

    if require_time_intel_disabled:
        if re.search(r"__PBI_TimeIntelligenceEnabled\s*=\s*1\b", model_text):
            errors.append(f"{model_tmdl}: __PBI_TimeIntelligenceEnabled must be 0")

    if not tables_dir.is_dir():
        errors.append(f"Missing definition/tables directory in {model_dir}")
        return errors

    for tmdl_path in sorted(tables_dir.glob("*.tmdl")):
        lines = tmdl_path.read_text(encoding="utf-8").splitlines()
        current_col: str | None = None
        for idx, raw_line in enumerate(lines, start=1):
            stripped = raw_line.strip()
            if require_time_intel_disabled and re.search(
                r"__PBI_TimeIntelligenceEnabled\s*=\s*1\b", stripped
            ):
                errors.append(f"{tmdl_path}:{idx}: __PBI_TimeIntelligenceEnabled must not be 1")
            if stripped.startswith("column "):
                current_col = _strip_quotes(stripped[len("column ") :])
            elif stripped.startswith(("measure ", "partition ", "table ")):
                current_col = None

            if (
                forbid_currency_on_pct_or_factor
                and current_col is not None
                and stripped.startswith("formatString:")
            ):
                fmt_val = stripped.split(":", 1)[1].strip()
                is_pct_or_factor = current_col.endswith("_pct") or "factor" in current_col
                if is_pct_or_factor and "$" in fmt_val:
                    errors.append(
                        f"{tmdl_path}:{idx}: column '{current_col}' has currency "
                        f"formatString '{fmt_val}'"
                    )

    return errors


def _iter_semantic_refs(node: Any) -> list[tuple[str, str]]:
    """Collect (Entity, Property) pairs from a PBIR visual JSON subtree."""
    refs: list[tuple[str, str]] = []
    if isinstance(node, dict):
        expr = node.get("Expression")
        prop = node.get("Property")
        if isinstance(expr, dict) and isinstance(prop, str):
            source_ref = expr.get("SourceRef")
            if isinstance(source_ref, dict) and isinstance(source_ref.get("Entity"), str):
                refs.append((source_ref["Entity"], prop))
        for value in node.values():
            refs.extend(_iter_semantic_refs(value))
    elif isinstance(node, list):
        for item in node:
            refs.extend(_iter_semantic_refs(item))
    return refs


def validate_report(
    report_dir: Path,
    *,
    expected_pages: Sequence[str] | None = None,
    check_canvas_bounds: bool = True,
) -> list[str]:
    """Validate PBIR structure, page metadata, and visual bounding boxes."""
    errors: list[str] = []
    pbir_path = report_dir / "definition.pbir"
    report_json = report_dir / "definition" / "report.json"
    pages_json = report_dir / "definition" / "pages" / "pages.json"

    for required in (pbir_path, report_json, pages_json):
        if not required.is_file():
            errors.append(f"Missing required PBIR file: {required}")

    if errors:
        return errors

    pbir_data = json.loads(pbir_path.read_text(encoding="utf-8"))
    by_path = pbir_data.get("datasetReference", {}).get("byPath", {}).get("path")
    if not by_path:
        errors.append(f"{pbir_path}: missing datasetReference.byPath.path")
    else:
        target_model = (report_dir / by_path).resolve()
        if not target_model.is_dir():
            errors.append(f"{pbir_path}: semantic model path does not exist: {by_path}")

    pages_meta = json.loads(pages_json.read_text(encoding="utf-8"))
    page_order = pages_meta.get("pageOrder", [])
    active_page = pages_meta.get("activePageName")

    if not page_order:
        errors.append(f"{pages_json}: pageOrder must not be empty")
    if active_page not in page_order:
        errors.append(f"{pages_json}: activePageName '{active_page}' is not in pageOrder")

    actual_display_names: list[str] = []
    for page_id in page_order:
        page_dir = report_dir / "definition" / "pages" / page_id
        page_file = page_dir / "page.json"
        if not page_file.is_file():
            errors.append(f"Missing page.json for pageOrder entry '{page_id}'")
            continue

        page_data = json.loads(page_file.read_text(encoding="utf-8"))
        display_name = page_data.get("displayName", "")
        actual_display_names.append(display_name)
        canvas_w = float(page_data.get("width", 1280))
        canvas_h = float(page_data.get("height", 720))

        visuals_dir = page_dir / "visuals"
        if not visuals_dir.is_dir():
            continue

        for visual_file in sorted(visuals_dir.glob("*/visual.json")):
            visual_data = json.loads(visual_file.read_text(encoding="utf-8"))
            pos = visual_data.get("position", {})
            x = pos.get("x")
            y = pos.get("y")
            w = pos.get("width")
            h = pos.get("height")
            z = pos.get("z")

            if any(v is None for v in (x, y, w, h)):
                errors.append(f"{visual_file}: incomplete position coordinates")
                continue

            if w <= 0 or h <= 0:
                errors.append(f"{visual_file}: width/height must be positive ({w}x{h})")

            if check_canvas_bounds and (
                x < 0 or y < 0 or (x + w) > canvas_w + 1.0 or (y + h) > canvas_h + 1.0
            ):
                errors.append(
                    f"{visual_file}: visual exceeds page canvas ({canvas_w}x{canvas_h}): "
                    f"x={x}, y={y}, w={w}, h={h}"
                )

            if z is not None and (not isinstance(z, int) or z < 0):
                errors.append(f"{visual_file}: z-order must be a non-negative integer, got {z!r}")
            for flt in visual_data.get("filterConfig", {}).get("filters", []):
                for cond in flt.get("filter", {}).get("Where", []):
                    if isinstance(cond, dict) and "Top" in cond.get("Condition", {}):
                        errors.append(f"{visual_file}: invalid PBIR filter Condition.Top")

    if expected_pages is not None and list(expected_pages) != actual_display_names:
        errors.append(
            f"{pages_json}: expected pages {list(expected_pages)}, found {actual_display_names}"
        )

    return errors


def validate_visual_bindings(report_dir: Path, model_dir: Path) -> list[str]:
    """Verify every semantic Entity.Property referenced in visuals exists in TMDL."""
    index = parse_tmdl_tables(model_dir)
    errors: list[str] = []
    pages_dir = report_dir / "definition" / "pages"
    if not pages_dir.is_dir():
        return [f"Missing pages directory: {pages_dir}"]

    for visual_file in sorted(pages_dir.glob("*/visuals/*/visual.json")):
        visual_data = json.loads(visual_file.read_text(encoding="utf-8"))
        for entity, prop in _iter_semantic_refs(visual_data):
            if entity not in index.tables:
                errors.append(f"{visual_file}: unknown semantic entity '{entity}'")
                continue
            valid_props = index.tables[entity] | index.measures.get(entity, set())
            if prop not in valid_props:
                errors.append(f"{visual_file}: property '{prop}' not found in table '{entity}'")
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate PBIR reports and TMDL models.")
    parser.add_argument("--root", type=Path, default=Path("."), help="Repository root path.")
    args = parser.parse_args(argv)

    root = args.root.resolve()
    all_errors: list[str] = []

    for model_dir in sorted(root.glob("*.SemanticModel")):
        all_errors.extend(validate_semantic_model(model_dir))

    for report_dir in sorted(root.glob("*.Report")):
        all_errors.extend(validate_report(report_dir))
        pbir_path = report_dir / "definition.pbir"
        if pbir_path.is_file():
            by_path = (
                json.loads(pbir_path.read_text(encoding="utf-8"))
                .get("datasetReference", {})
                .get("byPath", {})
                .get("path")
            )
            if by_path:
                model_dir = (report_dir / by_path).resolve()
                if model_dir.is_dir():
                    all_errors.extend(validate_visual_bindings(report_dir, model_dir))

    if all_errors:
        for err in all_errors:
            print(f"ERROR: {err}")
        return 1

    print("PBIP/TMDL validation PASSED.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
