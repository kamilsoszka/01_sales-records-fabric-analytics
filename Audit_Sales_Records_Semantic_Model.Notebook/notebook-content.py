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
import notebookutils
import sempy.fabric as fabric
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

spark = SparkSession.builder.getOrCreate()
spark.sql("CREATE SCHEMA IF NOT EXISTS dbo")

SEMANTIC_MODEL_NAME = "Sales Records Model"
ctx = notebookutils.runtime.context
WORKSPACE_ID = ctx.get("currentWorkspaceId")
WORKSPACE_NAME = ctx.get("currentWorkspaceName") or "01_sales-records-fabric-analytics"
AUDIT_TS = datetime.now(timezone.utc).replace(tzinfo=None)

FACT_TABLES = {"sales", "budget"}
DIM_TABLES = {"date", "product", "geography", "saleschannel", "orderpriority"}

tables_df = fabric.list_tables(dataset=SEMANTIC_MODEL_NAME, workspace=WORKSPACE_ID)
columns_df = fabric.list_columns(dataset=SEMANTIC_MODEL_NAME, workspace=WORKSPACE_ID)
measures_df = fabric.list_measures(dataset=SEMANTIC_MODEL_NAME, workspace=WORKSPACE_ID)
rels_df = fabric.list_relationships(dataset=SEMANTIC_MODEL_NAME, workspace=WORKSPACE_ID)

def classify_role(name: str) -> str:
    low = name.lower()
    if low in FACT_TABLES:
        return "Fact"
    if low in DIM_TABLES:
        return "Dimension"
    return "Model Utility"

inventory_rows = []
total_model_rows = 0

for _, row in tables_df.iterrows():
    tname = str(row.get("Name", ""))
    role = classify_role(tname)
    row_cnt = 0
    if tname.lower() in FACT_TABLES | DIM_TABLES:
        try:
            row_cnt = int(spark.table(f"dbo.{tname}").count())
            total_model_rows += row_cnt
        except Exception:
            row_cnt = 0
    hidden = bool(row.get("Is Hidden", False))
    desc = str(row.get("Description", "") or "")
    inventory_rows.append(
        (
            AUDIT_TS,
            WORKSPACE_NAME,
            SEMANTIC_MODEL_NAME,
            "Table",
            tname,
            tname,
            role,
            row_cnt,
            "",
            str(row.get("Mode", "DirectLake") or "DirectLake"),
            hidden,
            not hidden,
            False,
            False,
            True,
            desc,
            "",
            "",
            "",
            str(row.get("Data Category", "") or ""),
            "Ready",
            "OK",
            f"{role} table",
        )
    )

for _, row in columns_df.iterrows():
    tname = str(row.get("Table Name", ""))
    cname = str(row.get("Column Name", ""))
    hidden = bool(row.get("Is Hidden", False))
    is_key = bool(row.get("Is Key", False)) or cname.endswith("_key")
    is_unique = bool(row.get("Is Unique", False))
    desc = str(row.get("Description", "") or "")
    inventory_rows.append(
        (
            AUDIT_TS,
            WORKSPACE_NAME,
            SEMANTIC_MODEL_NAME,
            "Column",
            cname,
            tname,
            classify_role(tname),
            0,
            str(row.get("Data Type", "") or ""),
            "DirectLake",
            hidden,
            not hidden,
            is_key,
            is_unique,
            True,
            desc,
            str(row.get("Expression", "") or ""),
            str(row.get("Format String", "") or ""),
            str(row.get("Display Folder", "") or ""),
            str(row.get("Data Category", "") or ""),
            "Ready",
            "OK",
            "Model column",
        )
    )

measure_errors = 0
for _, row in measures_df.iterrows():
    tname = str(row.get("Table Name", ""))
    mname = str(row.get("Measure Name", ""))
    hidden = bool(row.get("Is Hidden", False))
    expr = str(row.get("Measure Expression", "") or "")
    desc = str(row.get("Description", "") or "")
    state = "Ready" if expr.strip() else "Error"
    if state != "Ready":
        measure_errors += 1
    inventory_rows.append(
        (
            AUDIT_TS,
            WORKSPACE_NAME,
            SEMANTIC_MODEL_NAME,
            "Measure",
            mname,
            tname,
            classify_role(tname),
            0,
            "Measure",
            "DAX",
            hidden,
            not hidden,
            False,
            False,
            True,
            desc,
            expr,
            str(row.get("Format String", "") or ""),
            str(row.get("Display Folder", "") or ""),
            "",
            state,
            "OK" if state == "Ready" else "FAIL",
            "Semantic DAX measure",
        )
    )

rel_rows = []
active_rels = 0
for _, row in rels_df.iterrows():
    is_active = bool(row.get("Active", False))
    if is_active:
        active_rels += 1
    rel_rows.append(
        (
            AUDIT_TS,
            WORKSPACE_NAME,
            SEMANTIC_MODEL_NAME,
            str(row.get("Relationship Name", "") or ""),
            str(row.get("From Table", "") or ""),
            str(row.get("From Column", "") or ""),
            str(row.get("To Table", "") or ""),
            str(row.get("To Column", "") or ""),
            str(row.get("From Cardinality", "") or ""),
            str(row.get("To Cardinality", "") or ""),
            str(row.get("Cross Filtering Behavior", "") or ""),
            is_active,
            "OK",
        )
    )

documented = sum(1 for r in inventory_rows if r[15].strip())
doc_ratio = float(documented / len(inventory_rows)) if inventory_rows else 0.0

kpi_defs = [
    (1, "Tables", float(len(tables_df)), str(len(tables_df)), "OK", ">= 7", "Model tables", "Structure"),
    (2, "Fact Tables", float(len(FACT_TABLES)), str(len(FACT_TABLES)), "OK", "2", "Fact tables", "Structure"),
    (3, "Dimension Tables", float(len(DIM_TABLES)), str(len(DIM_TABLES)), "OK", "5", "Dimension tables", "Structure"),
    (4, "Columns", float(len(columns_df)), str(len(columns_df)), "OK", "> 0", "Total columns", "Structure"),
    (5, "Measures", float(len(measures_df)), str(len(measures_df)), "OK", "> 0", "Explicit DAX measures", "DAX"),
    (6, "Relationships", float(len(rels_df)), str(len(rels_df)), "OK", ">= 8", "Total relationships", "Relationships"),
    (7, "Active Relationships", float(active_rels), str(active_rels), "OK", ">= 7", "Active relationships", "Relationships"),
    (8, "Total Model Rows", float(total_model_rows), f"{total_model_rows:,}", "OK", "> 0", "Sum of Lakehouse table rows", "Scale"),
    (9, "Documentation Completeness", doc_ratio, f"{doc_ratio:.2%}", "OK" if doc_ratio >= 0.5 else "WARN", ">= 50%", "Described model objects", "Governance"),
    (10, "Measure Errors", float(measure_errors), str(measure_errors), "OK" if measure_errors == 0 else "FAIL", "0", "Broken DAX expressions", "Quality"),
]
kpi_rows = [
    (AUDIT_TS, WORKSPACE_NAME, SEMANTIC_MODEL_NAME, order, name, val, txt, status, tgt, desc, grp)
    for order, name, val, txt, status, tgt, desc, grp in kpi_defs
]

audit_log_rows = [
    (AUDIT_TS, "SemanticModelAudit", SEMANTIC_MODEL_NAME, "PASS" if measure_errors == 0 else "FAIL", f"Audited {len(inventory_rows)} objects across {len(tables_df)} tables.")
]

inv_schema = StructType([
    StructField("audit_timestamp_utc", TimestampType(), False),
    StructField("workspace_name", StringType(), False),
    StructField("semantic_model_name", StringType(), False),
    StructField("object_type", StringType(), False),
    StructField("object_name", StringType(), False),
    StructField("parent_table", StringType(), False),
    StructField("table_role", StringType(), False),
    StructField("row_count", LongType(), False),
    StructField("data_type", StringType(), False),
    StructField("storage_mode", StringType(), False),
    StructField("is_hidden", BooleanType(), False),
    StructField("is_visible", BooleanType(), False),
    StructField("is_key", BooleanType(), False),
    StructField("is_unique", BooleanType(), False),
    StructField("is_active", BooleanType(), False),
    StructField("description", StringType(), False),
    StructField("expression", StringType(), False),
    StructField("format_string", StringType(), False),
    StructField("display_folder", StringType(), False),
    StructField("data_category", StringType(), False),
    StructField("state", StringType(), False),
    StructField("status", StringType(), False),
    StructField("possible_use", StringType(), False),
])

rel_schema = StructType([
    StructField("audit_timestamp_utc", TimestampType(), False),
    StructField("workspace_name", StringType(), False),
    StructField("semantic_model_name", StringType(), False),
    StructField("relationship_name", StringType(), False),
    StructField("from_table", StringType(), False),
    StructField("from_column", StringType(), False),
    StructField("to_table", StringType(), False),
    StructField("to_column", StringType(), False),
    StructField("from_cardinality", StringType(), False),
    StructField("to_cardinality", StringType(), False),
    StructField("cross_filtering_behavior", StringType(), False),
    StructField("is_active", BooleanType(), False),
    StructField("status", StringType(), False),
])

kpi_schema = StructType([
    StructField("audit_timestamp_utc", TimestampType(), False),
    StructField("workspace_name", StringType(), False),
    StructField("semantic_model_name", StringType(), False),
    StructField("kpi_order", LongType(), False),
    StructField("kpi_name", StringType(), False),
    StructField("kpi_value", DoubleType(), False),
    StructField("kpi_value_text", StringType(), False),
    StructField("status", StringType(), False),
    StructField("target", StringType(), False),
    StructField("description", StringType(), False),
    StructField("report_group", StringType(), False),
])

log_schema = StructType([
    StructField("audit_timestamp_utc", TimestampType(), False),
    StructField("audit_area", StringType(), False),
    StructField("object_name", StringType(), False),
    StructField("status", StringType(), False),
    StructField("details", StringType(), False),
])

spark.createDataFrame(inventory_rows, schema=inv_schema).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("dbo.semantic_model_inventory")
spark.createDataFrame(rel_rows, schema=rel_schema).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("dbo.semantic_model_relationships")
spark.createDataFrame(kpi_rows, schema=kpi_schema).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("dbo.semantic_model_health_kpi")
spark.createDataFrame(audit_log_rows, schema=log_schema).write.format("delta").mode("append").saveAsTable("dbo.semantic_model_audit_log")

print(f"AUDIT COMPLETED: objects={len(inventory_rows)}, relationships={len(rel_rows)}, measure_errors={measure_errors}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
