"""Positive and negative PySpark/chispa unit tests for data quality rules."""

from __future__ import annotations

from decimal import Decimal

import pytest
from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from sales_analytics.dq import (
    ColumnSpec,
    check_budget_invariants,
    check_referential_integrity,
    check_sales_invariants,
    check_unique_key,
    enforce_schema_strict,
)


def test_enforce_schema_strict_positive(spark: SparkSession) -> None:
    source_schema = StructType(
        [
            StructField("sales_key", StringType(), True),
            StructField("net_unit_price_usd", StringType(), True),
            StructField("units_sold", StringType(), True),
        ]
    )
    source_df = spark.createDataFrame([("101", "12.50", "4")], schema=source_schema)

    specs = [
        ColumnSpec("sales_key", "sales_key", "long", nullable=False),
        ColumnSpec("net_unit_price_usd", "unit_price", "decimal(18,2)", nullable=False),
        ColumnSpec("units_sold", "units_sold", "int", nullable=False),
    ]
    actual_df = enforce_schema_strict(source_df, specs)

    expected_schema = StructType(
        [
            StructField("sales_key", LongType(), True),
            StructField("unit_price", DecimalType(18, 2), True),
            StructField("units_sold", IntegerType(), True),
        ]
    )
    expected_df = spark.createDataFrame(
        [(101, Decimal("12.50"), 4)],
        schema=expected_schema,
    )
    assert_df_equality(actual_df, expected_df, ignore_nullable=True)


def test_enforce_schema_strict_rejects_cast_null_corruption(spark: SparkSession) -> None:
    source_df = spark.createDataFrame([("101", "not_a_number")], ["sales_key", "units_sold"])
    specs = [
        ColumnSpec("sales_key", "sales_key", "long", nullable=False),
        ColumnSpec("units_sold", "units_sold", "int", nullable=False),
    ]
    with pytest.raises(ValueError, match="Cast introduced NULL values"):
        enforce_schema_strict(source_df, specs)


def test_enforce_schema_strict_rejects_missing_source_column(spark: SparkSession) -> None:
    source_df = spark.createDataFrame([("101",)], ["sales_key"])
    specs = [
        ColumnSpec("sales_key", "sales_key", "long", nullable=False),
        ColumnSpec("missing_col", "missing_col", "int", nullable=False),
    ]
    with pytest.raises(ValueError, match="Missing required columns"):
        enforce_schema_strict(source_df, specs)


def test_check_unique_key_positive_and_duplicate_failure(spark: SparkSession) -> None:
    valid_df = spark.createDataFrame([(1, "A"), (2, "B")], ["sales_key", "code"])
    check_unique_key(valid_df, ["sales_key"])

    dup_df = spark.createDataFrame([(1, "A"), (1, "B")], ["sales_key", "code"])
    with pytest.raises(ValueError, match="Duplicate key combinations"):
        check_unique_key(dup_df, ["sales_key"])


def test_check_referential_integrity_positive_and_orphan_failure(spark: SparkSession) -> None:
    dim_df = spark.createDataFrame([(10,), (20,)], ["product_key"])
    valid_fact = spark.createDataFrame([(1, 10), (2, 20)], ["sales_key", "product_key"])
    assert check_referential_integrity(valid_fact, "product_key", dim_df, "product_key") == 0

    orphan_fact = spark.createDataFrame([(1, 10), (2, 999)], ["sales_key", "product_key"])
    with pytest.raises(ValueError, match="Referential integrity violation"):
        check_referential_integrity(orphan_fact, "product_key", dim_df, "product_key")


def test_check_sales_invariants_positive_and_arithmetic_failure(spark: SparkSession) -> None:
    valid_df = spark.createDataFrame(
        [(20250101, 20250105, 5, 10.0, 6.0, 50.0, 30.0, 20.0, 4, 4.0)],
        [
            "order_date_key",
            "ship_date_key",
            "units_sold",
            "unit_price",
            "unit_cost",
            "total_revenue",
            "total_cost",
            "total_profit",
            "delivery_days",
            "unit_margin",
        ],
    )
    result = check_sales_invariants(valid_df)
    assert all(count == 0 for count in result.values())

    bad_df = spark.createDataFrame(
        [(20250110, 20250105, 5, 10.0, 6.0, 50.0, 30.0, 99.0, 4, 4.0)],
        [
            "order_date_key",
            "ship_date_key",
            "units_sold",
            "unit_price",
            "unit_cost",
            "total_revenue",
            "total_cost",
            "total_profit",
            "delivery_days",
            "unit_margin",
        ],
    )
    with pytest.raises(ValueError, match="Sales domain/arithmetic invariant failures"):
        check_sales_invariants(bad_df)


def test_check_budget_invariants_positive_and_failure(spark: SparkSession) -> None:
    valid_df = spark.createDataFrame(
        [(100, 1000.0, 600.0, 400.0)],
        ["budget_units", "budget_revenue", "budget_cost", "budget_profit"],
    )
    result = check_budget_invariants(valid_df)
    assert all(count == 0 for count in result.values())

    bad_df = spark.createDataFrame(
        [(100, 1000.0, 600.0, 500.0)],
        ["budget_units", "budget_revenue", "budget_cost", "budget_profit"],
    )
    with pytest.raises(ValueError, match="Budget domain/arithmetic invariant failures"):
        check_budget_invariants(bad_df)
