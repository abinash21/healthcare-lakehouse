# Databricks notebook source
import json
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType, TimestampType
from datetime import datetime, UTC

# COMMAND ----------

with open("/Workspace/Users/abinashbordoloi2017@gmail.com/Healthcare-Lakehouse/pipeline_config.json") as f:
    config = json.load(f)

# COMMAND ----------

SILVER_TABLES = config["tables"]["silver"]
CATALOG       = config["catalog"]
DQ_TABLE      = f"{CATALOG}.silver.dq_results"

patients   = spark.table(SILVER_TABLES["patients"])
encounters = spark.table(SILVER_TABLES["encounters"])
vitals     = spark.table(SILVER_TABLES["vitals"])

run_ts = datetime.now(UTC)
results = []

print(f"DQ run started at: {run_ts}")

# COMMAND ----------

def check_not_null(df, table_name: str, col_name: str):
    total   = df.count()
    nulls   = df.filter(F.col(col_name).isNull()).count()
    pct_ok  = round((1 - nulls / total) * 100, 2) if total > 0 else 0.0
    status  = "PASS" if nulls == 0 else "FAIL"
    return {
        "run_ts": run_ts, "table": table_name, "check_type": "NOT_NULL",
        "column": col_name, "total_rows": total, "failed_rows": nulls,
        "pct_pass": pct_ok, "status": status
    }

# COMMAND ----------

def check_unique(df, table_name: str, col_name: str):
    total    = df.count()
    distinct = df.select(col_name).distinct().count()
    dupes    = total - distinct
    pct_ok   = round((distinct / total) * 100, 2) if total > 0 else 0.0
    status   = "PASS" if dupes == 0 else "FAIL"
    return {
        "run_ts": run_ts, "table": table_name, "check_type": "UNIQUE",
        "column": col_name, "total_rows": total, "failed_rows": dupes,
        "pct_pass": pct_ok, "status": status
    }

# COMMAND ----------

def check_range(df, table_name: str, col_name: str, min_val, max_val):
    total      = df.filter(F.col(col_name).isNotNull()).count()
    out_range  = df.filter(
        F.col(col_name).isNotNull() &
        ((F.col(col_name) < min_val) | (F.col(col_name) > max_val))
    ).count()
    pct_ok = round((1 - out_range / total) * 100, 2) if total > 0 else 0.0
    status = "PASS" if out_range == 0 else "WARN"
    return {
        "run_ts": run_ts, "table": table_name, "check_type": f"RANGE[{min_val},{max_val}]",
        "column": col_name, "total_rows": total, "failed_rows": out_range,
        "pct_pass": pct_ok, "status": status
    }

# COMMAND ----------

def check_referential(child_df, parent_df, child_table: str, join_col: str):
    orphans = child_df.join(parent_df.select(join_col), on=join_col, how="left_anti").count()
    total   = child_df.count()
    pct_ok  = round((1 - orphans / total) * 100, 2) if total > 0 else 0.0
    status  = "PASS" if orphans == 0 else "FAIL"
    return {
        "run_ts": run_ts, "table": child_table, "check_type": "REFERENTIAL_INTEGRITY",
        "column": join_col, "total_rows": total, "failed_rows": orphans,
        "pct_pass": pct_ok, "status": status
    }

# COMMAND ----------

dq_cfg = config["data_quality"]

# COMMAND ----------

for col in dq_cfg["patients"]["not_null_cols"]:
    results.append(check_not_null(patients, "silver.patients", col))

# COMMAND ----------

for col in dq_cfg["patients"]["unique_cols"]:
    results.append(check_unique(patients, "silver.patients", col))

# COMMAND ----------

print(f"Patient checks done: {len(results)} rules evaluated.")

# COMMAND ----------

enc_start = len(results)

# COMMAND ----------

for col in dq_cfg["encounters"]["not_null_cols"]:
    results.append(check_not_null(encounters, "silver.encounters", col))

# COMMAND ----------

for col in dq_cfg["encounters"]["unique_cols"]:
    results.append(check_unique(encounters, "silver.encounters", col))

# COMMAND ----------

results.append(check_referential(encounters, patients, "silver.encounters", "patient_id"))

print(f"Encounter checks done: {len(results) - enc_start} rules evaluated.")

# COMMAND ----------

vit_start = len(results)

# COMMAND ----------

for col in dq_cfg["vitals"]["not_null_cols"]:
    results.append(check_not_null(vitals, "silver.vitals", col))

# COMMAND ----------

for col, (mn, mx) in dq_cfg["vitals"]["range_checks"].items():
    results.append(check_range(vitals, "silver.vitals", col, mn, mx))

# COMMAND ----------

results.append(check_referential(vitals, patients, "silver.vitals", "patient_id"))

print(f"Vitals checks done: {len(results) - vit_start} rules evaluated.")

# COMMAND ----------

schema = StructType([
    StructField("run_ts",      TimestampType(), True),
    StructField("table",       StringType(),    True),
    StructField("check_type",  StringType(),    True),
    StructField("column",      StringType(),    True),
    StructField("total_rows",  LongType(),      True),
    StructField("failed_rows", LongType(),      True),
    StructField("pct_pass",    DoubleType(),    True),
    StructField("status",      StringType(),    True),
])

dq_df = spark.createDataFrame(results, schema=schema)

dq_df.write.format("delta").mode("append").option("mergeSchema","true").saveAsTable(DQ_TABLE)
print(f"✅ DQ results written to {DQ_TABLE}")

# COMMAND ----------

display(
    spark.table(DQ_TABLE)
    .filter(F.col("run_ts") == F.lit(run_ts))
    .orderBy("status", "table", "check_type")
)

# COMMAND ----------

display(
    spark.table(DQ_TABLE)
    .filter(F.col("run_ts") == F.lit(run_ts))
    .groupBy("status")
    .agg(F.count("*").alias("rule_count"))
    .orderBy("status")
)

# COMMAND ----------

fail_count = spark.table(DQ_TABLE).filter(
    (F.col("run_ts") == F.lit(run_ts)) & (F.col("status") == "FAIL")
).count()

# COMMAND ----------

if fail_count > 0:
    print(f"❌ {fail_count} DQ FAILURES detected — investigate before promoting to Gold.")
    raise Exception(f"Data quality gate failed: {fail_count} rule(s) failed.")
else:
    print("✅ All DQ checks passed. Pipeline is healthy.")