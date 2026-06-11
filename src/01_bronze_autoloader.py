# Databricks notebook source
import json
from pyspark.sql import functions as F
from pyspark.sql.types import *

# COMMAND ----------

with open("/Workspace/Users/abinashbordoloi2017@gmail.com/Healthcare-Lakehouse/pipeline_config.json") as f:
    config = json.load(f)

# COMMAND ----------

CATALOG          = config["catalog"]
RAW_BASE         = config["raw_base_path"]
CHECKPOINT_BASE  = config["checkpoint_base_path"]
BRONZE_TABLES    = config["tables"]["bronze"]
SCHEMA_HINTS     = config["autoloader"]["schema_hints"]
 
print(f"Raw base path   : {RAW_BASE}")
print(f"Checkpoint base : {CHECKPOINT_BASE}")
print(f"Trigger mode    : AvailableNow (serverless compatible)")

# COMMAND ----------

spark.sql("CREATE VOLUME IF NOT EXISTS healthcare_catalog.bronze.schemaLocation")

# COMMAND ----------

from pyspark.sql.functions import col
def ingest_with_autoloader(entity: str):
    raw_path        = f"{RAW_BASE}/{entity}/"
    checkpoint_path = f"{CHECKPOINT_BASE}/{entity}_bronze/"
    schema_path     = f"{CHECKPOINT_BASE}/{entity}_schema/"
    target_table    = BRONZE_TABLES[entity]
    schema_hint     = SCHEMA_HINTS[entity]

    print(f"▶ Starting Auto Loader stream: {entity}")
    print(f"  Source     : {raw_path}")
    print(f"  Target     : {target_table}")
    print(f"  Checkpoint : {checkpoint_path}")
    print(f"  Schema loc : {schema_path}")

    query = (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("cloudFiles.schemaHints", schema_hint)
            .option("cloudFiles.inferColumnTypes", "true")
            .option("cloudFiles.schemaLocation", schema_path)
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .option("header", "true")
            .load(raw_path)

            .withColumn("_ingested_at",  F.current_timestamp())
            .withColumn("_source_file",  col("_metadata.file_path"))  # ✅ UC-compatible
            .withColumn("_pipeline_run", F.lit("bronze_autoloader"))

            .writeStream
            .format("delta")
            .option("checkpointLocation", checkpoint_path)
            .option("mergeSchema", "true")
            .outputMode("append")
            .trigger(availableNow=True)
            .toTable(target_table)
    )

    query.awaitTermination()
    print(f"  ✅ Done: {entity}")
    return query

# COMMAND ----------

patients_stream = ingest_with_autoloader("patients")

# COMMAND ----------

encounters_stream = ingest_with_autoloader("encounters")

# COMMAND ----------

vitals_stream = ingest_with_autoloader("vitals")

# COMMAND ----------

import time
 
time.sleep(10)
 
for stream in spark.streams.active:
    print(f"\n📡 Stream: {stream.name or stream.id}")
    print(f"   Status : {stream.status['message']}")
    print(f"   Active : {stream.isActive}")

# COMMAND ----------

for entity, table in BRONZE_TABLES.items():
    try:
        count = spark.table(table).count()
        print(f"  {table}: {count:,} rows")
    except Exception as e:
        print(f"  {table}: (stream still initializing or table not yet created)")

# COMMAND ----------

display(spark.table(BRONZE_TABLES["patients"]).limit(5))

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {BRONZE_TABLES['patients']}"))

# COMMAND ----------

display(spark.sql(f"DESCRIBE DETAIL {BRONZE_TABLES['patients']}"))