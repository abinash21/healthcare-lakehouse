# Databricks notebook source
import json
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

with open("/Workspace/Users/abinashbordoloi2017@gmail.com/Healthcare-Lakehouse/pipeline_config.json") as f:
    config = json.load(f)

# COMMAND ----------

SILVER_TABLES = config["tables"]["silver"]
GOLD_TABLES   = config["tables"]["gold"]

# Shorthand references
patients   = spark.table(SILVER_TABLES["patients"])
encounters = spark.table(SILVER_TABLES["encounters"])
vitals     = spark.table(SILVER_TABLES["vitals"])

print("Silver tables loaded.")

# COMMAND ----------

enc_agg = (
    encounters.groupBy("patient_id")
    .agg(
        F.count("encounter_id").alias("total_encounters"),
        F.max("encounter_date").alias("last_encounter_date"),
        F.min("encounter_date").alias("first_encounter_date"),
        F.round(F.avg("length_of_stay_days"), 1).alias("avg_length_of_stay_days"),
        F.countDistinct("department").alias("departments_visited")
    )
)

# COMMAND ----------

window_last_enc = Window.partitionBy("patient_id").orderBy(F.col("encounter_date").desc())
last_dept = (
    encounters
    .withColumn("_rn", F.row_number().over(window_last_enc))
    .filter(F.col("_rn") == 1)
    .select("patient_id", F.col("department").alias("last_department"), "diagnosis_desc")
    .withColumnRenamed("diagnosis_desc", "last_diagnosis")
)

# COMMAND ----------

window_last_vital = Window.partitionBy("patient_id").orderBy(F.col("recorded_at").desc())
latest_vitals = (
    vitals
    .withColumn("_rn", F.row_number().over(window_last_vital))
    .filter(F.col("_rn") == 1)
    .select(
        "patient_id",
        F.col("heart_rate").alias("latest_heart_rate"),
        F.col("systolic_bp").alias("latest_systolic_bp"),
        F.col("diastolic_bp").alias("latest_diastolic_bp"),
        F.col("spo2").alias("latest_spo2"),
        F.col("temperature").alias("latest_temp_c"),
        F.col("recorded_at").alias("vitals_recorded_at")
    )
)

# COMMAND ----------

patient_summary = (
    patients
    .join(enc_agg,     on="patient_id", how="left")
    .join(last_dept,   on="patient_id", how="left")
    .join(latest_vitals, on="patient_id", how="left")
    .select(
        "patient_id", "first_name", "last_name", "age_years", "age_band",
        "gender", "blood_type",
        "total_encounters", "first_encounter_date", "last_encounter_date",
        "avg_length_of_stay_days", "departments_visited",
        "last_department", "last_diagnosis",
        "latest_heart_rate", "latest_systolic_bp", "latest_diastolic_bp",
        "latest_spo2", "latest_temp_c", "vitals_recorded_at",
        F.current_timestamp().alias("_gold_refreshed_at")
    )
)

# COMMAND ----------

patient_summary.write.format("delta").mode("overwrite").option("overwriteSchema","true").saveAsTable(GOLD_TABLES["patient_summary"])
print(f"✅ {GOLD_TABLES['patient_summary']}: {patient_summary.count():,} rows")
display(patient_summary.limit(5))

# COMMAND ----------

window_readmit = Window.partitionBy("patient_id").orderBy("encounter_date")

# COMMAND ----------

enc_with_prev = (
    encounters
    .withColumn("prev_discharge_date",
        F.lag("discharge_date").over(window_readmit)
    )
    .withColumn("days_since_last_discharge",
        F.datediff(F.col("encounter_date"), F.col("prev_discharge_date"))
    )
)

# COMMAND ----------

readmission_risk = (
    enc_with_prev
    .filter(
        F.col("days_since_last_discharge").isNotNull() &
        (F.col("days_since_last_discharge") <= 30)
    )
    .join(patients.select("patient_id", "first_name", "last_name", "age_years", "age_band"), on="patient_id")
    .select(
        "patient_id", "first_name", "last_name", "age_years", "age_band",
        "encounter_id",
        "encounter_date",
        "prev_discharge_date",
        "days_since_last_discharge",
        "department",
        "diagnosis_desc",
        F.current_timestamp().alias("_gold_refreshed_at")
    )
    .orderBy("days_since_last_discharge")
)

# COMMAND ----------

readmission_risk.write.format("delta").mode("overwrite").option("overwriteSchema","true").saveAsTable(GOLD_TABLES["readmission_risk"])
print(f"✅ {GOLD_TABLES['readmission_risk']}: {readmission_risk.count():,} rows")
display(readmission_risk.limit(10))

# COMMAND ----------

vitals_trend = (
    vitals
    .withColumn("week_start", F.date_trunc("week", F.col("recorded_at")))
    .groupBy("patient_id", "week_start")
    .agg(
        F.round(F.avg("heart_rate"),    1).alias("avg_heart_rate"),
        F.round(F.avg("systolic_bp"),   1).alias("avg_systolic_bp"),
        F.round(F.avg("diastolic_bp"),  1).alias("avg_diastolic_bp"),
        F.round(F.avg("spo2"),          2).alias("avg_spo2"),
        F.round(F.avg("temperature"),   2).alias("avg_temp_c"),
        F.count("vital_id").alias("reading_count")
    )
    .orderBy("patient_id", "week_start")
    .withColumn("_gold_refreshed_at", F.current_timestamp())
)

# COMMAND ----------

vitals_trend.write.format("delta").mode("overwrite").option("overwriteSchema","true").saveAsTable(GOLD_TABLES["vitals_trend"])
print(f"✅ {GOLD_TABLES['vitals_trend']}: {vitals_trend.count():,} rows")

# COMMAND ----------

encounter_volume = (
    encounters
    .groupBy("encounter_date", "department")
    .agg(
        F.count("encounter_id").alias("encounter_count"),
        F.countDistinct("patient_id").alias("unique_patients"),
        F.round(F.avg("length_of_stay_days"), 2).alias("avg_los_days")
    )
    .orderBy("encounter_date", "department")
    .withColumn("_gold_refreshed_at", F.current_timestamp())
)

# COMMAND ----------

encounter_volume.write.format("delta").mode("overwrite").option("overwriteSchema","true").saveAsTable(GOLD_TABLES["encounter_volume_daily"])
print(f"✅ {GOLD_TABLES['encounter_volume_daily']}: {encounter_volume.count():,} rows")
display(encounter_volume.limit(10))

# COMMAND ----------

for label, table in GOLD_TABLES.items():
    count = spark.table(table).count()
    print(f"  {table}: {count:,} rows")

# COMMAND ----------

display(spark.sql(f"""
    SELECT first_name, last_name, age_years, department,
           diagnosis_desc, days_since_last_discharge
    FROM {GOLD_TABLES['readmission_risk']}
    WHERE age_band = 'Senior'
      AND days_since_last_discharge <= 7
    ORDER BY days_since_last_discharge ASC
"""))