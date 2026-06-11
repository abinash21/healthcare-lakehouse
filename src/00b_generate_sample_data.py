# Databricks notebook source
pip install faker

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import json, random, uuid
from datetime import datetime, timedelta, date

from faker import Faker
import pandas as pd

# COMMAND ----------

with open("./pipeline_config.json") as f:
    config = json.load(f)

# COMMAND ----------

RAW_BASE = config["raw_base_path"]

fake = Faker("en_US")
Faker.seed(42)
random.seed(42)

# Tunable counts
NUM_PATIENTS    = 500
NUM_ENCOUNTERS  = 1_500
NUM_VITALS      = 6_000

# COMMAND ----------

DEPARTMENTS     = ["EMERGENCY", "CARDIOLOGY", "NEUROLOGY", "ONCOLOGY",
                   "ORTHOPAEDICS", "GENERAL MEDICINE", "PAEDIATRICS", "ICU"]

DIAGNOSIS_MAP   = {
    "EMERGENCY":        [("J18.9",  "Community-acquired pneumonia"),
                         ("S72.00", "Femoral neck fracture"),
                         ("I21.9",  "Acute myocardial infarction")],
    "CARDIOLOGY":       [("I50.9",  "Heart failure, unspecified"),
                         ("I48.91", "Unspecified atrial fibrillation"),
                         ("I10",    "Essential hypertension")],
    "NEUROLOGY":        [("G43.909","Migraine, unspecified"),
                         ("G35",    "Multiple sclerosis"),
                         ("I63.9",  "Cerebral infarction, unspecified")],
    "ONCOLOGY":         [("C34.10", "Malignant neoplasm of upper lobe, bronchus"),
                         ("C50.911","Malignant neoplasm of right breast"),
                         ("C18.9",  "Malignant neoplasm of colon")],
    "ORTHOPAEDICS":     [("M54.5",  "Low back pain"),
                         ("M17.11", "Primary osteoarthritis, right knee"),
                         ("S52.501","Fracture of lower end of radius")],
    "GENERAL MEDICINE": [("E11.9",  "Type 2 diabetes mellitus"),
                         ("J06.9",  "Acute upper respiratory infection"),
                         ("K21.0",  "GERD with oesophagitis")],
    "PAEDIATRICS":      [("J45.20", "Mild intermittent asthma"),
                         ("H66.90", "Otitis media, unspecified"),
                         ("A09",    "Infectious gastroenteritis")],
    "ICU":              [("A41.9",  "Sepsis, unspecified organism"),
                         ("J96.00", "Acute respiratory failure"),
                         ("N17.9",  "Acute kidney failure, unspecified")],
}

BLOOD_TYPES = ["A+", "A-", "B+", "B-", "AB+", "AB-", "O+", "O-"]

print(f"Generating: {NUM_PATIENTS} patients, {NUM_ENCOUNTERS} encounters, {NUM_VITALS} vitals")

# COMMAND ----------

def random_dob(min_age=1, max_age=90):
    days_back = random.randint(min_age * 365, max_age * 365)
    return (date.today() - timedelta(days=days_back)).strftime("%Y-%m-%d")

patients = []
patient_ids = [str(uuid.uuid4()) for _ in range(NUM_PATIENTS)]

# COMMAND ----------

for pid in patient_ids:
    gender = random.choice(["M", "F"])
    if gender == "M":
        name = (fake.first_name_male(), fake.last_name())
    else:
        name = (fake.first_name_female(), fake.last_name())

    patients.append({
        "patient_id":  pid,
        "first_name":  name[0],
        "last_name":   name[1],
        "dob":         random_dob(),
        "gender":      gender,
        "blood_type":  random.choice(BLOOD_TYPES),
        "email":       fake.email(),
        "phone":       fake.phone_number(),
        "address":     fake.address().replace("\n", ", "),
        "created_at":  fake.date_time_between(start_date="-5y", end_date="-1y")
                           .strftime("%Y-%m-%d %H:%M:%S"),
    })

patients_df = pd.DataFrame(patients)
print(f"✅ Patients: {len(patients_df):,} rows")
patients_df.head(3)

# COMMAND ----------

encounters = []
encounter_ids = []

for _ in range(NUM_ENCOUNTERS):
    pid       = random.choice(patient_ids)
    dept      = random.choice(DEPARTMENTS)
    diag_code, diag_desc = random.choice(DIAGNOSIS_MAP[dept])
    enc_date  = fake.date_between(start_date="-3y", end_date="today")
    los_days  = random.choices([0, 1, 2, 3, 5, 7, 14], weights=[30,20,15,10,10,10,5])[0]
    disch_date = enc_date + timedelta(days=los_days) if los_days > 0 else None
    eid       = str(uuid.uuid4())
    encounter_ids.append((eid, pid, enc_date))

    encounters.append({
        "encounter_id":   eid,
        "patient_id":     pid,
        "encounter_date": enc_date.strftime("%Y-%m-%d"),
        "department":     dept,
        "diagnosis_code": diag_code,
        "diagnosis_desc": diag_desc,
        "physician":      fake.name(),
        "discharge_date": disch_date.strftime("%Y-%m-%d") if disch_date else "",
        "created_at":     fake.date_time_between(
                              start_date=enc_date,
                              end_date=enc_date + timedelta(days=1)
                          ).strftime("%Y-%m-%d %H:%M:%S"),
    })

encounters_df = pd.DataFrame(encounters)
print(f"✅ Encounters: {len(encounters_df):,} rows")
encounters_df.head(3)

# COMMAND ----------

def rand_vitals(base_hr=75, base_sbp=120, base_dbp=80):
    hr    = max(40, min(180, int(random.gauss(base_hr,  15))))
    sbp   = max(80, min(200, int(random.gauss(base_sbp, 20))))
    dbp   = max(50, min(120, int(random.gauss(base_dbp, 12))))
    temp  = round(random.gauss(37.0, 0.6), 1)
    temp  = max(35.0, min(40.5, temp))
    spo2  = max(88,   min(100, int(random.gauss(97, 2))))
    wt    = round(random.gauss(75, 18), 1)
    wt    = max(30.0, min(180.0, wt))
    return hr, sbp, dbp, temp, spo2, wt

vitals = []
for _ in range(NUM_VITALS):
    eid, pid, enc_date = random.choice(encounter_ids)
    rec_dt = fake.date_time_between(
        start_date=enc_date,
        end_date=enc_date + timedelta(days=3)
    )
    hr, sbp, dbp, temp, spo2, wt = rand_vitals()

    vitals.append({
        "vital_id":     str(uuid.uuid4()),
        "patient_id":   pid,
        "encounter_id": eid,
        "recorded_at":  rec_dt.strftime("%Y-%m-%d %H:%M:%S"),
        "heart_rate":   hr,
        "systolic_bp":  sbp,
        "diastolic_bp": dbp,
        "temperature":  temp,
        "spo2":         spo2,
        "weight_kg":    wt,
    })

vitals_df = pd.DataFrame(vitals)
print(f"✅ Vitals: {len(vitals_df):,} rows")
vitals_df.head(3)

# COMMAND ----------

import os

# Convert pandas → Spark → write as CSV (so Auto Loader can discover them)
def write_to_volume(pd_df, entity: str):
    path = f"{RAW_BASE}/{entity}/"
    sp_df = spark.createDataFrame(pd_df)
    (sp_df.coalesce(1)
          .write
          .mode("overwrite")
          .option("header", "true")
          .csv(path))
    count = sp_df.count()
    print(f"  ✅ {entity}: {count:,} rows → {path}")

write_to_volume(patients_df,   "patients")
write_to_volume(encounters_df, "encounters")
write_to_volume(vitals_df,     "vitals")

# COMMAND ----------

# DBTITLE 1,Save Sample CSVs to Repo /data/sample/
sample_dir = "/Workspace/Users/abinashbordoloi2017@gmail.com/healthcare-lakehouse/data/sample"
dbutils.fs.mkdirs(f"file:{sample_dir}")

# Save smaller samples (50 rows) for GitHub readability
patients_df.head(50).to_csv(f"{sample_dir}/patients.csv",   index=False)
encounters_df.head(50).to_csv(f"{sample_dir}/encounters.csv", index=False)
vitals_df.head(50).to_csv(f"{sample_dir}/vitals.csv",       index=False)

print(f"✅ Sample CSVs (50 rows each) saved to {sample_dir}")

# COMMAND ----------

# DBTITLE 1,Sanity Checks
print("=== Data Summary ===")
print(f"Patients   : {len(patients_df):,} rows | Unique IDs: {patients_df['patient_id'].nunique():,}")
print(f"Encounters : {len(encounters_df):,} rows | Unique IDs: {encounters_df['encounter_id'].nunique():,}")
print(f"Vitals     : {len(vitals_df):,} rows | Unique IDs: {vitals_df['vital_id'].nunique():,}")
print()
print("=== Encounter Distribution by Department ===")
print(encounters_df["department"].value_counts().to_string())
print()
print("=== Blood Type Distribution ===")
print(patients_df["blood_type"].value_counts().to_string())
print()
print("✅ Sample data ready. Run notebook 01_bronze_autoloader.py next.")

# COMMAND ----------

# DBTITLE 1,Verify DBFS paths exist
for entity in ["patients", "encounters", "vitals"]:
    path = f"{RAW_BASE}/{entity}/"
    files = dbutils.fs.ls(path)
    csv_files = [f.name for f in files if f.name.endswith(".csv")]
    print(f"  {path}: {len(csv_files)} CSV file(s) → {csv_files}")