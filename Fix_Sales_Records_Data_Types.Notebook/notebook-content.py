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

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

spark = SparkSession.builder.getOrCreate()

# ============================================================
# CONFIGURATION
# ============================================================

SOURCE_PATH = "Files/raw/sales.parquet"
TARGET_TABLE = "dbo.sales"

EXPECTED_ROWS = 10_000_000
EXPECTED_COLUMNS = 17

DECIMAL_MONEY = DecimalType(18, 2)
DECIMAL_PERCENT = DecimalType(18, 4)

# ============================================================
# STEP 1 - VALIDATE ENVIRONMENT
# ============================================================

print("STEP 1: Validating environment")

if spark.catalog.tableExists(TARGET_TABLE):
    raise RuntimeError(
        f"{TARGET_TABLE} already exists. "
        "Existing data will not be overwritten."
    )

# ============================================================
# STEP 2 - READ SOURCE
# ============================================================

print("STEP 2: Reading source Parquet")

source_df = spark.read.parquet(SOURCE_PATH)

required_columns = [
    "sales_key",
    "order_id",
    "order_date_key",
    "ship_date_key",
    "product_key",
    "geography_key",
    "sales_channel_key",
    "order_priority_key",
    "units_sold",
    "net_unit_price_usd",
    "unit_cost_usd",
    "net_revenue_usd",
    "net_profit_usd",
    "profit_margin_pct",
    "delivery_days"
]

missing_columns = sorted(
    set(required_columns) - set(source_df.columns)
)

if missing_columns:
    raise ValueError(
        f"Missing source columns: {missing_columns}"
    )

source_count = source_df.count()

print(f"Source rows: {source_count:,}")

if source_count != EXPECTED_ROWS:
    raise ValueError(
        f"Expected {EXPECTED_ROWS:,} rows, "
        f"found {source_count:,}"
    )

# ============================================================
# STEP 3 - TRANSFORM DATA
# ============================================================

print("STEP 3: Transforming sales data")

sales_df = source_df.select(

    F.col("sales_key").cast("long").alias("sales_key"),

    F.col("order_id").cast("long").alias("order_id"),

    F.col("order_date_key")
        .cast("int").alias("order_date_key"),

    F.col("ship_date_key")
        .cast("int").alias("ship_date_key"),

    F.col("product_key")
        .cast("int").alias("product_key"),

    F.col("geography_key")
        .cast("int").alias("geography_key"),

    F.col("sales_channel_key")
        .cast("int").alias("sales_channel_key"),

    F.col("order_priority_key")
        .cast("int").alias("order_priority_key"),

    F.col("units_sold")
        .cast("int").alias("units_sold"),

    F.col("net_unit_price_usd")
        .cast(DECIMAL_MONEY).alias("unit_price"),

    F.col("unit_cost_usd")
        .cast(DECIMAL_MONEY).alias("unit_cost"),

    F.col("net_revenue_usd")
        .cast(DECIMAL_MONEY).alias("total_revenue"),

    (
        F.col("net_revenue_usd")
        - F.col("net_profit_usd")
    ).cast(DECIMAL_MONEY).alias("total_cost"),

    F.col("net_profit_usd")
        .cast(DECIMAL_MONEY).alias("total_profit"),

    F.col("delivery_days")
        .cast("int").alias("delivery_days"),

    (
        F.col("net_unit_price_usd")
        - F.col("unit_cost_usd")
    ).cast(DECIMAL_MONEY).alias("unit_margin"),

    F.col("profit_margin_pct")
        .cast(DECIMAL_PERCENT).alias("profit_margin_pct")

)

# ============================================================
# STEP 4 - VALIDATE TRANSFORMED DATA
# ============================================================

print("STEP 4: Validating transformed data")

if len(sales_df.columns) != EXPECTED_COLUMNS:
    raise ValueError(
        "Unexpected number of target columns."
    )

null_checks = [
    F.sum(
        F.when(F.col(column).isNull(), 1).otherwise(0)
    ).alias(column)
    for column in sales_df.columns
]

null_results = sales_df.agg(*null_checks).first().asDict()

print("Null counts:")
for column, count in null_results.items():
    print(f"{column}: {count}")

# Validate required identifiers and financial measures.
critical_columns = [
    "sales_key",
    "order_id",
    "product_key",
    "units_sold",
    "unit_price",
    "unit_cost",
    "total_revenue",
    "total_cost",
    "total_profit"
]

invalid_columns = [
    column
    for column in critical_columns
    if null_results[column] > 0
]

if invalid_columns:
    raise ValueError(
        f"Null values in critical columns: {invalid_columns}"
    )

# ============================================================
# STEP 5 - CREATE DELTA TABLE
# ============================================================

print("STEP 5: Creating Delta table")

spark.sql("CREATE SCHEMA IF NOT EXISTS dbo")

sales_df.write \
    .format("delta") \
    .mode("errorifexists") \
    .saveAsTable(TARGET_TABLE)

# ============================================================
# STEP 6 - VERIFY DELTA TABLE
# ============================================================

print("STEP 6: Verifying Delta table")

result_df = spark.table(TARGET_TABLE)

actual_rows = result_df.count()
actual_columns = len(result_df.columns)

if actual_rows != EXPECTED_ROWS:
    raise RuntimeError(
        f"Row count mismatch: {actual_rows:,}"
    )

if actual_columns != EXPECTED_COLUMNS:
    raise RuntimeError(
        f"Column count mismatch: {actual_columns}"
    )

print("=" * 60)
print("SALES DELTA TABLE CREATED SUCCESSFULLY")
print("=" * 60)

print(f"Table: {TARGET_TABLE}")
print(f"Rows: {actual_rows:,}")
print(f"Columns: {actual_columns}")
print("Format: Delta")
print("Status: PASS")

result_df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
