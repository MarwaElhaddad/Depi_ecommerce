# Depi_ecommerce

An End-to-End E-Commerce Data Integration, ETL, Star Schema Warehouse, and BI Analytics Pipeline.

## Target Audience
* Data Analysts
* Business Intelligence (BI) Analysts
* Data Engineers[cite: 1]

## Data Source
8 CSV files from the [Kaggle Synthetic U.S. E-Commerce Dataset (1M Orders)](https://www.kaggle.com/datasets/limjeongeun/synthetic-u-s-e-commerce-dataset-1m-orders) (`customers`, `sellers`, `products`, `geolocation`, `orders`, `order_items`, `order_payments`, `order_reviews`). Place the raw CSV files inside `include/data/raw_data/` before running the pipeline.[cite: 1]

## Tech Stack
* **Orchestration:** Apache Airflow (Astronomer / Astro CLI)
* **Containerization:** Docker
* **Storage / OLAP Engine:** DuckDB (`include/data/ecommerce.duckdb`)
* **Big Data Transformation:** PySpark
* **Data Warehouse Modeling & Testing:** dbt (`dbt-core`, `dbt-duckdb`)
* **Interactive Dashboard & Export:** Streamlit, Plotly, OpenPyXL
* **Streaming / Messaging:** Kafka (`confluent-kafka`)[cite: 1]

---

## Pipeline Architecture (`raw` → `ods` → `stg` → `dwh` → `BI`)

1. **Ingestion (`raw` → `ods`)**
   * `include/py_scripts/load_to_ods.py` ingests all 8 raw CSV datasets into DuckDB under the `ods` schema as `VARCHAR` tables.
   * `include/py_scripts/view_ods.py` validates row counts and previews sample records.
2. **Cleaning & Deduplication (`ods` → `stg`)**
   * `include/pyspark_jobs/transform_to_stg.py` enforces proper data types, deduplicates records, and generates surrogate keys across all 8 tables in the `stg` schema via intermediate Parquet staging.
   * `include/py_scripts/view_stg.py` verifies the staged tables.
3. **Star Schema Modeling & Data Quality (`stg` → `dwh`)**
   * `include/dbt_project/` builds 5 dimension tables (`dim_customer`, `dim_seller`, `dim_product`, `dim_order`, `dim_date`) and 1 line-item fact table (`fact_order`) in the `dwh` schema.
   * `dbt build` runs **34 automated data quality tests** covering surrogate key uniqueness, non-null constraints, and foreign-key referential integrity across all dimensions (including role-playing `purchase_date_key` and `shipping_date_key` links to `dim_date`).
   * `include/py_scripts/view_dwh.py` inspects the final Star Schema tables and row counts.
4. **End-to-End Orchestration**
   * `dags/ecommerce_etl_dag.py` (`ecommerce_etl_pipeline`) schedules and executes the entire workflow daily via the Airflow TaskFlow API:
     ```text
     load_to_ods >> transform_to_stg >> build_dwh_star_schema
     ```
5. **Interactive BI Dashboard & Excel Reporting**
   * `dashboard/app.py` connects to `include/data/ecommerce.duckdb` in read-only mode to display executive KPIs, interactive Plotly visuals, sidebar filters (Purchase Year, Product Category, Customer State), and 1-click multi-sheet `.xlsx` export.

---

## Project Structure

```text
├── dags/
│   └── ecommerce_etl_dag.py          # Main Airflow DAG orchestrating ODS, STG, and DWH
├── dashboard/
│   └── app.py                        # Streamlit + Plotly interactive BI dashboard & Excel export
├── include/
│   ├── data/
│   │   └── raw_data/                 # Raw Kaggle CSV files & local ecommerce.duckdb (gitignored)
│   ├── dbt_project/
│   │   ├── macros/                   # Custom schema routing macro (generate_schema_name.sql)
│   │   ├── models/
│   │   │   ├── staging/              # stg source declarations (sources.yml)
│   │   │   └── marts/                # 5 dimensions, fact_order, and 34 schema tests (schema.yml)
│   │   ├── dbt_project.yml           # dbt project configuration
│   │   └── profiles.yml              # DuckDB connection profile
│   ├── py_scripts/                   # DuckDB ODS loader & schema inspection scripts (view_ods/stg/dwh)
│   └── pyspark_jobs/                 # PySpark cleaning, typing & surrogate key transformations
├── Dockerfile                        # Astro runtime image with Java, PySpark & dbt-duckdb
└── requirements.txt                  # Python dependencies