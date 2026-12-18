"""Reusable PySpark schema-enforcement and data-quality validation checks."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DataType


@dataclass(frozen=True)
class ColumnSpec:
    """Mapping from source column name to target name and Spark SQL data type."""

    source_name: str
    target_name: str
    data_type: str | DataType
    nullable: bool = False


def check_required_columns(df: DataFrame, required_columns: Sequence[str]) -> None:
    """Raise ValueError if any required column is missing from the DataFrame."""
    missing = sorted(set(required_columns) - set(df.columns))
    if missing:
        raise ValueError(f"Missing required columns: {missing}")


def enforce_schema_strict(
    df: DataFrame,
    specs: Sequence[ColumnSpec],
) -> DataFrame:
    """Project, rename, and cast columns while failing on cast-induced NULLs.

    If a source value is non-null before casting and becomes null after casting,
    a ValueError is raised instead of silently dropping corrupt values.
    """
    check_required_columns(df, [spec.source_name for spec in specs])

    cast_null_checks = [
        F.sum(
            F.when(
                F.col(spec.source_name).isNotNull()
                & F.col(spec.source_name).cast(spec.data_type).isNull(),
                1,
            ).otherwise(0)
        ).alias(spec.target_name)
        for spec in specs
    ]
    cast_failures_row = df.agg(*cast_null_checks).first()
    if cast_failures_row is not None:
        cast_failures = {
            name: count for name, count in cast_failures_row.asDict().items() if (count or 0) > 0
        }
        if cast_failures:
            raise ValueError(f"Cast introduced NULL values in columns: {cast_failures}")

    projected_df = df.select(
        *[F.col(spec.source_name).cast(spec.data_type).alias(spec.target_name) for spec in specs]
    )

    non_nullable_cols = [spec.target_name for spec in specs if not spec.nullable]
    if non_nullable_cols:
        check_non_null_columns(projected_df, non_nullable_cols)

    return projected_df


def check_non_null_columns(df: DataFrame, columns: Sequence[str]) -> None:
    """Raise ValueError if any specified column contains NULL values."""
    check_required_columns(df, columns)
    if not columns:
        return
    agg_exprs = [
        F.sum(F.when(F.col(col_name).isNull(), 1).otherwise(0)).alias(col_name)
        for col_name in columns
    ]
    row = df.agg(*agg_exprs).first()
    if row is None:
        return
    nulls = {col_name: count for col_name, count in row.asDict().items() if (count or 0) > 0}
    if nulls:
        raise ValueError(f"NULL values found in non-nullable columns: {nulls}")


def check_unique_key(df: DataFrame, key_columns: Sequence[str]) -> None:
    """Raise ValueError if key_columns contain NULLs or duplicate combinations."""
    check_required_columns(df, key_columns)
    check_non_null_columns(df, key_columns)
    duplicate_count = df.groupBy(*key_columns).count().filter(F.col("count") > 1).count()
    if duplicate_count > 0:
        raise ValueError(
            f"Duplicate key combinations found for {list(key_columns)}: {duplicate_count}"
        )


def check_referential_integrity(
    fact_df: DataFrame,
    fk_column: str,
    dim_df: DataFrame,
    pk_column: str,
) -> int:
    """Verify every non-null foreign key in fact_df exists in dim_df.

    Returns 0 on success and raises ValueError if orphan keys exist.
    """
    check_required_columns(fact_df, [fk_column])
    check_required_columns(dim_df, [pk_column])

    orphan_count = (
        fact_df.select(F.col(fk_column).alias("_fk"))
        .filter(F.col("_fk").isNotNull())
        .distinct()
        .join(
            dim_df.select(F.col(pk_column).alias("_pk")).distinct(),
            F.col("_fk") == F.col("_pk"),
            how="left_anti",
        )
        .count()
    )
    if orphan_count > 0:
        raise ValueError(
            f"Referential integrity violation: {orphan_count} orphan keys in "
            f"{fk_column} -> {pk_column}"
        )
    return orphan_count


def check_sales_invariants(sales_df: DataFrame, tolerance: float = 0.02) -> dict[str, int]:
    """Validate domain and arithmetic invariants on the sales fact DataFrame."""
    required = [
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
    ]
    check_required_columns(sales_df, required)

    checks: Mapping[str, F.Column] = {
        "non_positive_units": F.col("units_sold") <= 0,
        "negative_unit_price": F.col("unit_price") < 0,
        "negative_unit_cost": F.col("unit_cost") < 0,
        "ship_before_order": F.col("ship_date_key") < F.col("order_date_key"),
        "negative_delivery_days": F.col("delivery_days") < 0,
        "profit_mismatch": (
            F.abs(F.col("total_profit") - (F.col("total_revenue") - F.col("total_cost")))
            > tolerance
        ),
        "unit_margin_mismatch": (
            F.abs(F.col("unit_margin") - (F.col("unit_price") - F.col("unit_cost"))) > tolerance
        ),
    }

    agg_exprs = [
        F.sum(F.when(condition, 1).otherwise(0)).alias(name) for name, condition in checks.items()
    ]
    row = sales_df.agg(*agg_exprs).first()
    counts = {name: int(row[name] or 0) for name in checks} if row is not None else {}
    failures = {name: count for name, count in counts.items() if count > 0}
    if failures:
        raise ValueError(f"Sales domain/arithmetic invariant failures: {failures}")
    return counts


def check_budget_invariants(budget_df: DataFrame, tolerance: float = 0.02) -> dict[str, int]:
    """Validate domain and arithmetic invariants on the budget fact DataFrame."""
    required = ["budget_units", "budget_revenue", "budget_cost", "budget_profit"]
    check_required_columns(budget_df, required)

    checks: Mapping[str, F.Column] = {
        "negative_budget_units": F.col("budget_units") < 0,
        "negative_budget_revenue": F.col("budget_revenue") < 0,
        "negative_budget_cost": F.col("budget_cost") < 0,
        "budget_profit_mismatch": (
            F.abs(F.col("budget_profit") - (F.col("budget_revenue") - F.col("budget_cost")))
            > tolerance
        ),
    }

    agg_exprs = [
        F.sum(F.when(condition, 1).otherwise(0)).alias(name) for name, condition in checks.items()
    ]
    row = budget_df.agg(*agg_exprs).first()
    counts = {name: int(row[name] or 0) for name in checks} if row is not None else {}
    failures = {name: count for name, count in counts.items() if count > 0}
    if failures:
        raise ValueError(f"Budget domain/arithmetic invariant failures: {failures}")
    return counts
