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

from datetime import datetime, timezone
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

spark = SparkSession.builder.getOrCreate()
spark.sql("CREATE SCHEMA IF NOT EXISTS dbo")

VALIDATION_TABLE = "dbo.analytics_layer_validation"
run_ts = datetime.now(timezone.utc).replace(tzinfo=None)

EXPECTED_TABLES = {
    "sales": (10_000_000, 17, ("sales_key",)),
    "budget": (204_316, 16, ("budget_key",)),
    "date": (2_191, 22, ("date_key",)),
    "product": (240, 24, ("product_key",)),
    "geography": (30, 18, ("geography_key",)),
    "saleschannel": (2, 9, ("sales_channel_key",)),
    "orderpriority": (4, 8, ("order_priority_key",)),
}

FOREIGN_KEYS = [
    ("sales", "order_date_key", "date", "date_key"),
    ("sales", "ship_date_key", "date", "date_key"),
    ("sales", "product_key", "product", "product_key"),
    ("sales", "geography_key", "geography", "geography_key"),
    ("sales", "sales_channel_key", "saleschannel", "sales_channel_key"),
    ("sales", "order_priority_key", "orderpriority", "order_priority_key"),
    ("budget", "budget_month_key", "date", "date_key"),
    ("budget", "product_key", "product", "product_key"),
]

records = []

# 1. Row count, schema width, and primary key uniqueness
for table_name, (exp_rows, exp_cols, pk_cols) in EXPECTED_TABLES.items():
    full_name = f"dbo.{table_name}"
    try:
        df = spark.table(full_name)
        actual_rows = df.count()
        actual_cols = len(df.columns)
        dup_pk = df.groupBy(*pk_cols).count().filter(F.col("count") > 1).count()
        null_pk = df.filter(
            F.expr(" OR ".join([f"{col} IS NULL" for col in pk_cols]))
        ).count()

        passed = (
            actual_rows == exp_rows
            and actual_cols == exp_cols
            and dup_pk == 0
            and null_pk == 0
        )
        records.append(
            (
                run_ts,
                full_name,
                exp_cols,
                actual_cols,
                actual_rows,
                "PASS" if actual_cols == exp_cols else "FAIL",
                "PASS" if passed else "FAIL",
                None if passed else (
                    f"exp_rows={exp_rows}, dup_pk={dup_pk}, null_pk={null_pk}"
                ),
            )
        )
    except Exception as exc:
        records.append((run_ts, full_name, exp_cols, 0, 0, "FAIL", "FAIL", str(exc)[:4000]))

# 2. Budget multi-version business grain check
budget_df = spark.table("dbo.budget")
budget_grain_dups = (
    budget_df.groupBy("budget_month_key", "product_key", "region", "budget_version")
    .count()
    .filter(F.col("count") > 1)
    .count()
)
records.append(
    (
        run_ts,
        "dbo.budget[grain]",
        4,
        4,
        budget_grain_dups,
        "PASS",
        "PASS" if budget_grain_dups == 0 else "FAIL",
        None if budget_grain_dups == 0 else f"Duplicate grain rows: {budget_grain_dups}",
    )
)

# 3. Referential integrity across all 8 FK relationships
for fact_tbl, fk_col, dim_tbl, pk_col in FOREIGN_KEYS:
    orphans = (
        spark.table(f"dbo.{fact_tbl}")
        .select(F.col(fk_col).alias("_fk"))
        .distinct()
        .join(
            spark.table(f"dbo.{dim_tbl}").select(F.col(pk_col).alias("_pk")).distinct(),
            F.col("_fk") == F.col("_pk"),
            how="left_anti",
        )
        .count()
    )
    records.append(
        (
            run_ts,
            f"fk:{fact_tbl}.{fk_col}->{dim_tbl}.{pk_col}",
            1,
            1,
            orphans,
            "PASS",
            "PASS" if orphans == 0 else "FAIL",
            None if orphans == 0 else f"Orphan foreign keys: {orphans}",
        )
    )

# 4. Domain & arithmetic invariants on sales and budget
sales_bad = spark.table("dbo.sales").filter(
    (F.col("units_sold") <= 0)
    | (F.col("unit_price") < 0)
    | (F.col("unit_cost") < 0)
    | (F.col("ship_date_key") < F.col("order_date_key"))
    | (F.col("delivery_days") < 0)
    | (F.abs(F.col("total_profit") - (F.col("total_revenue") - F.col("total_cost"))) > 0.02)
).count()
records.append(
    (
        run_ts,
        "dq:sales_invariants",
        1,
        1,
        sales_bad,
        "PASS",
        "PASS" if sales_bad == 0 else "FAIL",
        None if sales_bad == 0 else f"Sales invariant violations: {sales_bad}",
    )
)

budget_bad = budget_df.filter(
    (F.col("budget_units") < 0)
    | (
        F.abs(
            F.col("budget_profit_usd")
            - (F.col("budget_revenue_usd") - F.col("budget_cost_usd"))
        )
        > 0.02
    )
).count()
records.append(
    (
        run_ts,
        "dq:budget_invariants",
        1,
        1,
        budget_bad,
        "PASS",
        "PASS" if budget_bad == 0 else "FAIL",
        None if budget_bad == 0 else f"Budget invariant violations: {budget_bad}",
    )
)

validation_schema = StructType(
    [
        StructField("validation_timestamp_utc", TimestampType(), False),
        StructField("source_table", StringType(), False),
        StructField("expected_column_count", LongType(), False),
        StructField("actual_column_count", LongType(), False),
        StructField("actual_row_count", LongType(), False),
        StructField("schema_status", StringType(), False),
        StructField("validation_status", StringType(), False),
        StructField("error_message", StringType(), True),
    ]
)

validation_df = spark.createDataFrame(records, schema=validation_schema)
validation_df.write.format("delta").mode("overwrite").option(
    "overwriteSchema", "true"
).saveAsTable(VALIDATION_TABLE)

validation_df.orderBy("source_table").show(truncate=False)

failed = validation_df.filter(F.col("validation_status") != "PASS").count()
if failed > 0:
    raise RuntimeError(f"Analytics layer validation failed. Failed checks: {failed}")

print(f"VALIDATION PASSED: {len(records)} checks passed. Evidence: {VALIDATION_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
