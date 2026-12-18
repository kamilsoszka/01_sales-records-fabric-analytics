"""Unit tests verifying 10M Lakehouse schema contracts and DQ integration."""

from __future__ import annotations

from pyspark.sql import SparkSession

from sales_analytics.contracts import (
    CSV_TABLE_SPECS,
    EXPECTED_COLUMN_COUNTS,
    EXPECTED_ROW_COUNTS,
    FOREIGN_KEYS,
    PRIMARY_KEYS,
    SALES_SPECS,
)
from sales_analytics.dq import check_budget_invariants, enforce_schema_strict


def test_contract_dimensions_and_counts_match_expected() -> None:
    assert EXPECTED_COLUMN_COUNTS == {
        "sales": 17,
        "budget": 16,
        "date": 22,
        "product": 24,
        "geography": 18,
        "saleschannel": 9,
        "orderpriority": 8,
    }
    assert EXPECTED_ROW_COUNTS["sales"] == 10_000_000
    assert EXPECTED_ROW_COUNTS["budget"] == 204_316
    assert set(PRIMARY_KEYS) == set(EXPECTED_COLUMN_COUNTS)
    assert len(FOREIGN_KEYS) == 8
    assert len(SALES_SPECS) == 17


def test_enforce_budget_contract_positive_and_invariant(spark: SparkSession) -> None:
    raw_budget = spark.createDataFrame(
        [
            (
                "1",
                "20210101",
                "1",
                "APAC",
                "Original",
                "Zero-Based Rolling Forecast",
                "2463",
                "78705.99",
                "3806.22",
                "64986.29",
                "13719.70",
                "9101.64",
                "17.4300",
                "5.0000",
                "Approved_Board",
                "FP&A Global",
            )
        ],
        [spec.source_name for spec in CSV_TABLE_SPECS["budget"]],
    )
    typed_budget = enforce_schema_strict(raw_budget, CSV_TABLE_SPECS["budget"])
    renamed = (
        typed_budget.withColumnRenamed("budget_revenue_usd", "budget_revenue")
        .withColumnRenamed("budget_cost_usd", "budget_cost")
        .withColumnRenamed("budget_profit_usd", "budget_profit")
    )
    result = check_budget_invariants(renamed)
    assert all(v == 0 for v in result.values())
