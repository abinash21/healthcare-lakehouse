# Databricks notebook source
import json

# COMMAND ----------

with open("./pipeline_config.json") as f:
    config = json.load(f)

# COMMAND ----------

CATALOG = config["catalog"]
print(f"Target catalog: {CATALOG}")

# COMMAND ----------

spark.sql(f"""
    CREATE CATALOG IF NOT EXISTS {CATALOG}
    COMMENT 'Healthcare Lakehouse — Medallion Architecture Demo'
""")

# COMMAND ----------

spark.sql(f"USE CATALOG {CATALOG}")
print(f"✅ Catalog '{CATALOG}' ready.")

# COMMAND ----------

for layer, schema_name in config["schemas"].items():
    spark.sql(f"""
        CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema_name}
        COMMENT '{layer.capitalize()} layer — {
            "Raw ingested data" if layer=="bronze" else
            "Cleaned & conformed data" if layer=="silver" else
            "Aggregated analytics-ready tables"
        }'
    """)
    print(f"✅ Schema '{CATALOG}.{schema_name}' ready.")

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))

# COMMAND ----------

print("🏥 Unity Catalog setup complete!")
print(f"  Catalog  : {CATALOG}")
print(f"  Schemas  : bronze, silver, gold")
print(f"  Next step: Run notebook 01_bronze_autoloader.py")

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS healthcare_catalog.landing")
spark.sql("CREATE VOLUME IF NOT EXISTS healthcare_catalog.landing.raw")
spark.sql("CREATE VOLUME IF NOT EXISTS healthcare_catalog.landing.checkpoints")
print("✅ Volumes ready — now re-run the write_to_volume cells")