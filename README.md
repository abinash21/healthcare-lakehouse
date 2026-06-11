# Healthcare Lakehouse

An end-to-end Databricks Lakehouse project demonstrating Medallion Architecture for healthcare analytics using Unity Catalog, Delta Lake, Auto Loader, Structured Streaming, and Lakeview Dashboards.

---

## Architecture

```text
Raw Healthcare Files
        │
        ▼
Bronze Layer
        │
        ▼
Silver Layer
        │
        ▼
Gold Layer
        │
        ▼
Dashboards and Analytics
```

---

## Project Structure

```text
healthcare-lakehouse/
│
├── README.md
├── databricks.yml
├── pipeline_config.json
└── src/
    ├── 00_setup_unity_catalog.py
    ├── 00b_generate_sample_data.py
    ├── 01_bronze_autoloader.py
    ├── 02_silver_transform.py
    ├── 03_gold_aggregations.py
    └── 04_data_quality_checks.py
    └── Healthcare Lakehouse Visualization.lvdash.json
```

---

## Medallion Architecture

### Bronze Layer

Ingests raw healthcare records using Auto Loader and stores them in Delta tables.

### Silver Layer

Performs cleansing, standardization, and enrichment.

### Gold Layer

Creates analytical tables for reporting and dashboards.

---

## Pipeline Flow

1. Create Unity Catalog objects.
2. Generate sample healthcare data.
3. Ingest raw files into Bronze tables.
4. Clean and transform records into Silver tables.
5. Create business aggregates in Gold tables.
6. Execute data quality checks.

---

## Gold Tables

- `patient_summary`
- `readmission_risk`
- `vitals_trend`
- `encounter_volume_daily`

---

## Dashboard Metrics

### Patient Summary

- Total Patients
- Average Length of Stay
- Average Heart Rate

### Encounter Analytics

- Encounter Volume Trend
- Readmission Risk by Department
- Daily Encounter Counts

### Patient Demographics

- Age Band Distribution
- Gender Distribution
- Blood Type Distribution

### Vitals Analytics

- Daily Average Heart Rate
- Daily Average Blood Pressure

---

## Technologies

- Databricks
- Unity Catalog
- Delta Lake
- Structured Streaming
- Auto Loader
- PySpark
- Databricks SQL
- Lakeview Dashboards

---

## Recommended Runtime

- Databricks Runtime 15.4 LTS or higher

---

## Deployment

### Validate the bundle

```bash
databricks bundle validate
```

### Deploy resources

```bash
databricks bundle deploy
```

### Run the pipeline

```bash
databricks bundle run healthcare_pipeline
```

---

## Components

| Layer | Technology |
|---------|------------|
| Ingestion | Auto Loader |
| Storage | Delta Lake |
| Governance | Unity Catalog |
| Processing | PySpark + Structured Streaming |
| Analytics | Databricks SQL |
| Visualization | Lakeview Dashboards |

---

## License

This project is intended for educational and demonstration purposes.