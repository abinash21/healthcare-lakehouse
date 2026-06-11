# Databricks notebook source
import json
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# COMMAND ----------

with open("/Workspace/Users/abinashbordoloi2017@gmail.com/Healthcare-Lakehouse/pipeline_config.json") as f:
    config = json.load(f)

# COMMAND ----------

CATALOG        = config["catalog"]
BRONZE_TABLES  = config["tables"]["bronze"]
SILVER_TABLES  = config["tables"]["silver"]

print("Bronze tables:", BRONZE_TABLES)
print("Silver tables:", SILVER_TABLES)

# COMMAND ----------

def merge_to_silver(source_df, target_table: str, merge_key: str, update_condition: str = None):
    """
    Upserts source_df into target Delta table using MERGE.
    - Inserts new rows
    - Updates existing rows (SCD Type 1 — overwrites)
    - Idempotent: safe to re-run
    """
    # Add silver audit cols
    source_df = source_df.withColumn("_silver_updated_at", F.current_timestamp())
    
    # Register as a temp view so we can reference it in SQL MERGE
    tmp_view = f"_tmp_{target_table.replace('.', '_')}"
    source_df.createOrReplaceTempView(tmp_view)

    # Create table on first run if it doesn't exist
    spark.sql(f"CREATE TABLE IF NOT EXISTS {target_table} AS SELECT * FROM {tmp_view} WHERE 1=0")

    # SQL MERGE — fully serverless + UC compatible
    spark.sql(f"""
        MERGE INTO {target_table} AS target
        USING {tmp_view} AS source
        ON target.{merge_key} = source.{merge_key}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    count = spark.table(target_table).count()
    print(f"  ✅ Merged into {target_table} — {count:,} rows total")

# COMMAND ----------

bronze_patients = spark.table(BRONZE_TABLES["patients"])

# COMMAND ----------

window_latest = Window.partitionBy("patient_id").orderBy(F.col("created_at").desc())

# COMMAND ----------

silver_patients = (
    bronze_patients
    # Dedup
    .withColumn("_row_num", F.row_number().over(window_latest))
    .filter(F.col("_row_num") == 1)
    .drop("_row_num")

    # Clean & cast
    .withColumn("first_name",  F.trim(F.initcap(F.col("first_name"))))
    .withColumn("last_name",   F.trim(F.initcap(F.col("last_name"))))
    .withColumn("email",       F.lower(F.trim(F.col("email"))))
    .withColumn("gender",      F.upper(F.trim(F.col("gender"))))
    .withColumn("dob",         F.to_date(F.col("dob"), "yyyy-MM-dd"))

    # Derived columns
    .withColumn("age_years",
        F.floor(F.datediff(F.current_date(), F.col("dob")) / 365.25).cast("int")
    )
    .withColumn("age_band",
        F.when(F.col("age_years") < 18,  "Paediatric")
         .when(F.col("age_years") < 40,  "Young Adult")
         .when(F.col("age_years") < 65,  "Adult")
         .otherwise("Senior")
    )

    # Drop raw audit cols
    .drop("_ingested_at", "_source_file", "_pipeline_run")
    .filter(F.col("patient_id").isNotNull())
)

# COMMAND ----------

print(f"Silver patients: {silver_patients.count():,} rows")
display(silver_patients.limit(5))

# COMMAND ----------

merge_to_silver(silver_patients, SILVER_TABLES["patients"], "patient_id")

# COMMAND ----------

bronze_encounters = spark.table(BRONZE_TABLES["encounters"])

# COMMAND ----------

window_enc = Window.partitionBy("encounter_id").orderBy(F.col("created_at").desc())

# COMMAND ----------

silver_encounters = (
    bronze_encounters
    .withColumn("_row_num", F.row_number().over(window_enc))
    .filter(F.col("_row_num") == 1)
    .drop("_row_num")

    # Cast dates
    .withColumn("encounter_date",  F.to_date(F.col("encounter_date"),  "yyyy-MM-dd"))
    .withColumn("discharge_date",  F.to_date(F.col("discharge_date"),  "yyyy-MM-dd"))

    # Derived: length of stay (days)
    .withColumn("length_of_stay_days",
        F.when(
            F.col("discharge_date").isNotNull(),
            F.datediff(F.col("discharge_date"), F.col("encounter_date"))
        ).otherwise(F.lit(None).cast("int"))
    )

    # Standardise department
    .withColumn("department", F.upper(F.trim(F.col("department"))))

    .drop("_ingested_at", "_source_file", "_pipeline_run")
    .filter(F.col("encounter_id").isNotNull() & F.col("patient_id").isNotNull())
)

# COMMAND ----------

print(f"Silver encounters: {silver_encounters.count():,} rows")
display(silver_encounters.limit(5))

# COMMAND ----------

merge_to_silver(silver_encounters, SILVER_TABLES["encounters"], "encounter_id")

# COMMAND ----------

bronze_vitals = spark.table(BRONZE_TABLES["vitals"])

# COMMAND ----------

silver_vitals = (
    bronze_vitals
    .withColumn("recorded_at", F.to_timestamp(F.col("recorded_at")))

    # Range validation — null out physiologically impossible values
    .withColumn("heart_rate",
        F.when((F.col("heart_rate") >= 30) & (F.col("heart_rate") <= 250), F.col("heart_rate"))
    )
    .withColumn("spo2",
        F.when((F.col("spo2") >= 70) & (F.col("spo2") <= 100), F.col("spo2"))
    )
    .withColumn("systolic_bp",
        F.when((F.col("systolic_bp") >= 60) & (F.col("systolic_bp") <= 250), F.col("systolic_bp"))
    )
    .withColumn("temperature",
        F.when((F.col("temperature") >= 34.0) & (F.col("temperature") <= 42.0), F.col("temperature"))
    )

    # Derived: MAP (Mean Arterial Pressure)
    .withColumn("map_mmhg",
        F.round(
            (F.col("systolic_bp") + 2 * F.col("diastolic_bp")) / 3, 1
        )
    )

    .drop("_ingested_at", "_source_file", "_pipeline_run")
    .filter(F.col("vital_id").isNotNull())
)

# COMMAND ----------

print(f"Silver vitals: {silver_vitals.count():,} rows")
display(silver_vitals.limit(5))

# COMMAND ----------

merge_to_silver(silver_vitals, SILVER_TABLES["vitals"], "vital_id")

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {SILVER_TABLES['patients']}"))

# COMMAND ----------

display(spark.sql(f"""
    SELECT patient_id, first_name, last_name, age_years
    FROM {SILVER_TABLES['patients']} VERSION AS OF 0
    LIMIT 5
"""))

# COMMAND ----------

orphan_encounters = (
    spark.table(SILVER_TABLES["encounters"])
    .join(spark.table(SILVER_TABLES["patients"]), on="patient_id", how="left_anti")
)

# COMMAND ----------

orphan_count = orphan_encounters.count()
print(f"⚠️  Orphan encounters (no matching patient): {orphan_count}")
if orphan_count > 0:
    display(orphan_encounters.limit(10))