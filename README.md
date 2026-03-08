# NYC TLC Taxi Lakehouse on Databricks (DLT + Delta)

A production-like **Databricks Lakehouse** project that processes **real NYC TLC Yellow Taxi trip data**
(Parquet) plus the official taxi zone lookup table (CSV) into a **Bronze/Silver/Gold** model.

## What this project is (logic)
**Input**
- Monthly Yellow Taxi trip Parquet file(s) from the NYC TLC public distribution (CloudFront).
- Taxi zone lookup table (CSV) from the same distribution.

**Processing**
- Bronze: ingest raw files as-is to Delta tables using Auto Loader.
- Silver: standardize schema, filter obvious bad records, compute a deterministic `trip_key`, de-duplicate.
- Gold: build a fact table enriched with pickup/dropoff zone names, plus analytics marts (KPIs).

**Output**
- Delta tables in your catalog/schema:
  - `bronze_yellow_trips`, `bronze_taxi_zones`
  - `silver_yellow_trips`
  - `gold_fact_yellow_trips`
  - `gold_kpi_daily_borough`, `gold_top_routes_daily`

## Why this is good for Junior Data Engineer roles
- **Databricks**: Workflows (Jobs) + Asset Bundles (IaC)
- **Spark/PySpark**: cleaning, enrichment, aggregations
- **Delta Lake**: managed tables, partitioning, incremental ingestion
- **Data quality**: expectations in DLT (drop/flag bad rows)
- **SQL**: marts queries (and you can extend them)

## Repo structure
- `databricks.yml` – bundle root (variables for catalog/schema/paths)
- `resources/` – bundle resources: Jobs + DLT pipeline
- `pipelines/nyc_taxi_dlt.py` – DLT Bronze/Silver/Gold logic
- `src/ingestion/download_tlc.py` – downloads real TLC files into DBFS raw landing zone
- `sql/marts/` – example SQL queries you can run on Gold tables

## Quick start (Databricks Asset Bundles)
1) Configure Databricks CLI profile (OAuth recommended):
   https://docs.databricks.com/en/dev-tools/cli/index.html

2) Deploy & run (dev target):
```bash
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run -t dev nyc_taxi_daily_job
```

### Notes
- Default raw landing path:
  `dbfs:/tmp/nyc_taxi/raw`
- Default downloads **1 month** (configurable) to keep it lightweight.
- If you want more months, change the job parameters in `resources/jobs.yml`.
