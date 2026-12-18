# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "78d6335e-ef6b-43d4-9b61-7a7480ea7596",
# META       "default_lakehouse_name": "SalesRecordsLakehouse",
# META       "default_lakehouse_workspace_id": "4e609ca2-4ac4-4f95-865c-809888b75e38",
# META       "known_lakehouses": [
# META         {
# META           "id": "78d6335e-ef6b-43d4-9b61-7a7480ea7596"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.parquet.vorder.enabled", "true")
spark.sql("CREATE SCHEMA IF NOT EXISTS dbo")

SALES_SOURCE_PATH = "Files/raw/sales.parquet"

SALES_SPECS = [
    ("sales_key", "sales_key", "long", False),
    ("order_id", "order_id", "long", False),
    ("order_date_key", "order_date_key", "int", False),
    ("ship_date_key", "ship_date_key", "int", False),
    ("product_key", "product_key", "int", False),
    ("geography_key", "geography_key", "int", False),
    ("sales_channel_key", "sales_channel_key", "int", False),
    ("order_priority_key", "order_priority_key", "int", False),
    ("units_sold", "units_sold", "int", False),
    ("net_unit_price_usd", "unit_price", "decimal(18,2)", False),
    ("unit_cost_usd", "unit_cost", "decimal(18,2)", False),
    ("net_revenue_usd", "total_revenue", "decimal(18,2)", False),
    ("__computed_total_cost__", "total_cost", "decimal(18,2)", False),
    ("net_profit_usd", "total_profit", "decimal(18,2)", False),
    ("delivery_days", "delivery_days", "int", False),
    ("__computed_unit_margin__", "unit_margin", "decimal(18,2)", False),
    ("profit_margin_pct", "profit_margin_pct", "decimal(18,4)", False),
]

CSV_TABLE_SCHEMAS = {
    "budget": [
        ("budget_key", "long", False),
        ("budget_month_key", "int", False),
        ("product_key", "int", False),
        ("region", "string", False),
        ("budget_version", "string", False),
        ("budget_method", "string", False),
        ("budget_units", "long", False),
        ("budget_revenue_usd", "decimal(18,2)", False),
        ("budget_tax_usd", "decimal(18,2)", False),
        ("budget_cost_usd", "decimal(18,2)", False),
        ("budget_profit_usd", "decimal(18,2)", False),
        ("budget_net_profit_usd", "decimal(18,2)", False),
        ("budget_profit_margin_pct", "decimal(18,4)", False),
        ("variance_tolerance_pct", "decimal(18,4)", False),
        ("approval_status", "string", False),
        ("owner_department", "string", False),
    ],
    "date": [
        ("date_key", "int", False),
        ("full_date", "date", False),
        ("year", "int", False),
        ("quarter_number", "int", False),
        ("quarter_name", "string", False),
        ("year_quarter", "string", False),
        ("fiscal_year", "int", False),
        ("fiscal_quarter", "string", False),
        ("month_number", "int", False),
        ("month_name", "string", False),
        ("month_short_name", "string", False),
        ("year_month", "string", False),
        ("week_number", "int", False),
        ("day_of_month", "int", False),
        ("day_of_week_number", "int", False),
        ("day_of_week_name", "string", False),
        ("is_weekend", "boolean", False),
        ("is_business_day", "boolean", False),
        ("is_holiday", "boolean", False),
        ("holiday_name", "string", True),
        ("is_q4_peak", "boolean", False),
        ("season", "string", False),
    ],
    "product": [
        ("product_key", "int", False),
        ("sku_code", "string", False),
        ("item_type", "string", False),
        ("subcategory", "string", False),
        ("brand", "string", False),
        ("price_tier", "string", False),
        ("product_name", "string", False),
        ("product_sort_order", "int", False),
        ("base_unit_price_usd", "decimal(18,2)", False),
        ("base_unit_cost_usd", "decimal(18,2)", False),
        ("unit_weight_kg", "decimal(10,4)", False),
        ("supplier_id", "string", False),
        ("supplier_name", "string", False),
        ("country_of_origin", "string", False),
        ("is_perishable", "boolean", False),
        ("shelf_life_days", "int", True),
        ("fragility_rating", "string", False),
        ("reorder_point_units", "int", False),
        ("lead_time_days", "int", False),
        ("tax_category", "string", False),
        ("is_active", "boolean", False),
        ("launch_year", "int", False),
        ("sustainability_score", "decimal(6,2)", False),
        ("product_description", "string", False),
    ],
    "geography": [
        ("geography_key", "int", False),
        ("country", "string", False),
        ("iso_code_2", "string", False),
        ("iso_code_3", "string", False),
        ("region", "string", False),
        ("subregion", "string", False),
        ("market_weight", "decimal(10,4)", False),
        ("regional_price_index", "decimal(10,4)", False),
        ("base_transit_days", "int", False),
        ("vat_rate", "decimal(10,4)", False),
        ("local_currency", "string", False),
        ("fx_rate_to_usd", "decimal(14,6)", False),
        ("timezone_utc_offset", "decimal(5,2)", False),
        ("gdpr_regulated", "boolean", False),
        ("data_residency_zone", "string", False),
        ("economic_tier", "string", False),
        ("phone_prefix", "string", False),
        ("geography_name", "string", False),
    ],
    "saleschannel": [
        ("sales_channel_key", "int", False),
        ("sales_channel", "string", False),
        ("sales_channel_name", "string", False),
        ("channel_sort_order", "int", False),
        ("channel_fee_pct", "decimal(10,4)", False),
        ("channel_type", "string", False),
        ("requires_3ds_auth", "boolean", False),
        ("avg_conversion_rate", "decimal(10,4)", False),
        ("support_tier", "string", False),
    ],
    "orderpriority": [
        ("order_priority_key", "int", False),
        ("order_priority_code", "string", False),
        ("order_priority_name", "string", False),
        ("priority_sort_order", "int", False),
        ("shipping_multiplier", "decimal(10,4)", False),
        ("max_handling_days", "int", False),
        ("sla_delivery_days", "int", False),
        ("escalation_required", "boolean", False),
    ],
}

EXPECTED_ROWS = {
    "sales": 10_000_000,
    "budget": 204_316,
    "date": 2_191,
    "product": 240,
    "geography": 30,
    "saleschannel": 2,
    "orderpriority": 4,
}


def validate_no_cast_or_required_nulls(
    source_df: DataFrame,
    typed_df: DataFrame,
    specs: list[tuple[str, str, str, bool]],
    table_name: str,
) -> None:
    cast_exprs = [
        F.sum(
            F.when(
                F.col(src).isNotNull() & F.col(src).cast(dtype).isNull(),
                1,
            ).otherwise(0)
        ).alias(tgt)
        for src, tgt, dtype, _ in specs
        if not src.startswith("__computed_")
    ]
    cast_row = source_df.agg(*cast_exprs).first()
    if cast_row is not None:
        failures = {k: v for k, v in cast_row.asDict().items() if (v or 0) > 0}
        if failures:
            raise ValueError(f"[{table_name}] Cast introduced NULLs: {failures}")

    non_nullable = [tgt for _, tgt, _, nullable in specs if not nullable]
    null_exprs = [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in non_nullable]
    null_row = typed_df.agg(*null_exprs).first()
    if null_row is not None:
        failures = {k: v for k, v in null_row.asDict().items() if (v or 0) > 0}
        if failures:
            raise ValueError(f"[{table_name}] NULLs in required columns: {failures}")


# 1. Idempotently process 10M sales.parquet -> dbo.sales
raw_sales_df = (
    spark.read.parquet(SALES_SOURCE_PATH)
    .withColumn("__computed_total_cost__", F.col("net_revenue_usd") - F.col("net_profit_usd"))
    .withColumn("__computed_unit_margin__", F.col("net_unit_price_usd") - F.col("unit_cost_usd"))
)

missing_sales_cols = sorted(
    {src for src, _, _, _ in SALES_SPECS} - set(raw_sales_df.columns)
)
if missing_sales_cols:
    raise ValueError(f"Missing columns in {SALES_SOURCE_PATH}: {missing_sales_cols}")

typed_sales_df = raw_sales_df.select(
    *[F.col(src).cast(dtype).alias(tgt) for src, tgt, dtype, _ in SALES_SPECS]
)
validate_no_cast_or_required_nulls(raw_sales_df, typed_sales_df, SALES_SPECS, "dbo.sales")

typed_sales_df.write.format("delta").mode("overwrite").option(
    "overwriteSchema", "true"
).saveAsTable("dbo.sales")

# 2. Enforce strict types on all 6 CSV-sourced Delta tables
for table_name, cols in CSV_TABLE_SCHEMAS.items():
    full_name = f"dbo.{table_name}"
    temp_name = f"dbo.{table_name}_typed_tmp"
    src_df = spark.table(full_name)

    missing_cols = sorted({c for c, _, _ in cols} - set(src_df.columns))
    if missing_cols:
        raise ValueError(f"Missing columns in {full_name}: {missing_cols}")

    specs = [(c, c, dtype, nullable) for c, dtype, nullable in cols]
    typed_df = src_df.select(*[F.col(c).cast(dtype).alias(c) for c, dtype, _ in cols])
    validate_no_cast_or_required_nulls(src_df, typed_df, specs, full_name)

    typed_df.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(temp_name)
    spark.table(temp_name).write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(full_name)
    spark.sql(f"DROP TABLE IF EXISTS {temp_name}")

# 3. Verify row counts for all 7 tables
print("DATA TYPE ENFORCEMENT & ROW COUNT VERIFICATION")
print("=" * 72)
for table_name, expected_rows in EXPECTED_ROWS.items():
    actual_rows = spark.table(f"dbo.{table_name}").count()
    if actual_rows != expected_rows:
        raise RuntimeError(
            f"Row count mismatch on dbo.{table_name}: "
            f"expected={expected_rows:,}, actual={actual_rows:,}"
        )
    print(f"PASS: dbo.{table_name} | rows={actual_rows:,}")

print("FINAL STATUS: PASS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
