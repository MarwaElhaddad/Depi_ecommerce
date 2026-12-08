# Depi_ecommerce

An End-to-End E-Commerce Data Integration, ETL, Star Schema Warehouse, Real-Time Streaming Prototype, and BI Analytics Pipeline built on the **Medallion Architecture** (`Bronze` → `Silver` → `Gold`).

---

## Architecture & Data Model Overview

![End-to-End Medallion Pipeline Infographic](docs/infographic2.jpeg)

![E-Commerce Star Schema & Medallion Architecture](docs/data_modeling.jpeg)

### Key Project Highlights
- **Medallion Architecture (`raw` → `ods` → `stg` → `dwh`):** End-to-end automated ETL orchestrated via **Apache Airflow (Astro)**, **PySpark**, **dbt**, and **DuckDB**, validated by **34 automated dbt data quality tests**.
- **Dual-Role Parquet Strategy:** Ephemeral columnar Parquet files decouple DuckDB and PySpark across 2.19M+ line items without JVM memory bottlenecks, while ZSTD-compressed Gold Parquet exports (`dwh_parquet/`) enable driver-free **Power BI** reporting.
- **Interactive & Static BI Dashboards (`dashboard/`):** Includes an interactive **Streamlit + Plotly** web application (`app.py`) with 1-click `.xlsx` export, plus an automated **Matplotlib** executive report generator (`matplotlib_dashboard.py`).
- **Real-Time Streaming Prototype (`kafka_sandbox/`):** Self-contained **Apache Kafka (KRaft)** producer/consumer sandbox demonstrating live order event ingestion into an isolated DuckDB Bronze table.
- **Cloud Portability (`create_fabric_sample.py`):** Generates relationally consistent sample CSV datasets for replicating the Medallion Star Schema in **Microsoft Fabric**.

---

## Target Audience & Data Source

- **Target Audience:** Data Engineers, Data Analysts, and Business Intelligence (BI) Analysts.
- **Dataset:** 8 CSV files from the [Kaggle Synthetic U.S. E-Commerce Dataset (1M Orders)](https://www.kaggle.com/datasets/limjeongeun/synthetic-u-s-e-commerce-dataset-1m-orders) (`customers`, `sellers`, `products`, `geolocation`, `orders`, `order_items`, `order_payments`, `order_reviews`).
- **Placement:** Download and place the 8 raw CSV files inside `include/data/raw_data/` before running the pipeline.

---

## Tech Stack

| Layer / Role | Technologies |
| :--- | :--- |
| **Orchestration & Containers** | Apache Airflow (Astronomer / Astro CLI), Docker |
| **Storage & OLAP Engine** | DuckDB (`include/data/ecommerce.duckdb`), Apache Parquet (Snappy & ZSTD) |
| **Distributed Processing** | PySpark |
| **Warehouse Modeling & Testing** | dbt (`dbt-core`, `dbt-duckdb`) |
| **BI & Visualization** | Streamlit, Plotly, Matplotlib, OpenPyXL, Power BI |
| **Streaming Prototype** | Apache Kafka 3.8 (KRaft mode), `confluent-kafka` |

---

## Pipeline Architecture (`raw` → `ods` → `stg` → `dwh` → `BI`)

1. **Bronze Ingestion (`raw` → `ods`):**
   - `include/py_scripts/load_to_ods.py` ingests all 8 raw CSV datasets into DuckDB under the `ods` schema as `VARCHAR` tables.
   - `include/py_scripts/view_ods.py` validates row counts and previews sample records.
2. **Silver Cleaning & Deduplication (`ods` → `stg`):**
   - `include/pyspark_jobs/transform_to_stg.py` enforces data types, deduplicates lookup tables, pre-aggregates payments/reviews, and generates surrogate keys across all 8 tables in the `stg` schema via intermediate Parquet staging.
   - `include/py_scripts/view_stg.py` verifies the staged tables.
3. **Gold Star Schema & Data Quality (`stg` → `dwh`):**
   - `include/dbt_project/` builds 5 dimension tables (`dim_customer`, `dim_seller`, `dim_product`, `dim_order`, `dim_date`) and 1 line-item fact table (`fact_order`) in the `dwh` schema.
   - `dbt build` runs **34 automated data quality tests** covering surrogate key uniqueness, non-null constraints, and foreign-key referential integrity (including role-playing `purchase_date_key` and `shipping_date_key` links to `dim_date`).
   - `include/py_scripts/view_dwh.py` inspects the final Star Schema tables and row counts.
4. **End-to-End Airflow Orchestration:**
   - `dags/ecommerce_etl_dag.py` (`ecommerce_etl_pipeline`) executes the workflow via the Airflow TaskFlow API:
     ```text
     load_to_ods >> transform_to_stg >> build_dwh_star_schema
     ```

---

## Project Structure

```text
├── dags/
│   └── ecommerce_etl_dag.py              # Main Airflow DAG orchestrating ODS, STG, and DWH
├── dashboard/
│   ├── app.py                            # Streamlit + Plotly interactive BI dashboard & Excel export
│   └── matplotlib_dashboard.py           # Static high-resolution executive dashboard generator
├── docs/
│   └── data_modeling.jpeg                # Star Schema 
│   └── inforgraphic.jpeg                 # Medallion Architecture infographic       
├── include/
│   ├── data/
│   │   └── raw_data/                     # Raw Kaggle CSV files & local ecommerce.duckdb (gitignored)
│   ├── dbt_project/
│   │   ├── macros/                       # Custom schema routing macro (generate_schema_name.sql)
│   │   ├── models/
│   │   │   ├── staging/                  # stg source declarations (sources.yml)
│   │   │   └── marts/                    # 5 dimensions, fact_order, and 34 schema tests (schema.yml)
│   │   ├── dbt_project.yml               # dbt project configuration
│   │   └── profiles.yml                  # DuckDB connection profile
│   ├── py_scripts/
│   │   ├── load_to_ods.py                # Bronze CSV -> DuckDB ODS loader
│   │   ├── view_ods.py / view_stg.py / view_dwh.py  # Layer inspection utilities
│   │   ├── export_dwh_parquet.py         # Exports Gold Star Schema to ZSTD Parquet for Power BI
│   │   └── create_fabric_sample.py       # Generates relationally consistent sample CSVs for Fabric
│   └── pyspark_jobs/
│       └── transform_to_stg.py           # PySpark cleaning, typing & surrogate key transformations
├── kafka_sandbox/
│   ├── docker-compose.yml                # Isolated single-node Apache Kafka KRaft broker
│   ├── producer.py                       # Streams sample order events in interactive batches of 25
│   ├── consumer.py                       # Consumes live events into isolated sandbox_stream.duckdb
│   └── view_stream.py                    # Read-only inspector for streamed Kafka events
├── Dockerfile                            # Astro runtime image with Java, PySpark & dbt-duckdb
└── requirements.txt                      # Python dependencies
```

## Step-by-Step Setup & Execution Guide
**Prerequisites**
 - Docker Desktop (running)
 - Astronomer Astro CLI (astro)
 - Python 3.11+ with virtual environment (.venv)
 - All 8 Kaggle CSV files placed inside include/data/raw_data/

**Section 1: Run the Core ETL Pipeline (Airflow + PySpark + dbt + DuckDB)**
- Start the local Astro Airflow environment:
```powershell  
astro dev start --wait 240s
```
Trigger the DAG:
 - Open the Airflow UI at http://localhost:8080 (default login: admin / admin).
 - Unpause and trigger ecommerce_etl_pipeline.
 - Wait for load_to_ods, transform_to_stg, and build_dwh_star_schema (including all 34 dbt tests) to turn green.

Verify each Medallion layer locally (optional):
```powershell  
.\.venv\Scripts\Activate.ps1
python include/py_scripts/view_ods.py
python include/py_scripts/view_stg.py
python include/py_scripts/view_dwh.py
```

Stop Astro containers when finished (to free RAM):
```powershell  
astro dev stop
```

**Section 2: Launch the BI Dashboards & Power BI Parquet Export**
Activate your local virtual environment:
```powershell  
.\.venv\Scripts\Activate.ps1
```

- Run the Interactive Streamlit Dashboard (with Excel export):
```powershell  
streamlit run dashboard/app.py
```
Opens at http://localhost:8501 with filters for Purchase Year, Product Category, and Customer State.

- Export Gold Star Schema to ZSTD Parquet (for Power BI) & Generate Static Report:
```powershell  
python include/py_scripts/export_dwh_parquet.py
python dashboard/matplotlib_dashboard.py
```
Exports all 6 Star Schema tables to include/data/dwh_parquet/ and saves dashboard/depi_ecommerce_dashboard.png.

**Section 3: Run the Isolated Kafka Real-Time Streaming Sandbox**
(Keep Astro stopped during this demo to save memory; this sandbox runs in its own isolated container and database.)

- Start the single-node Kafka KRaft container:
in PowerShell run:
```powershell  
docker compose -f kafka_sandbox/docker-compose.yml up -d
```
- Terminal 1 — Start the Kafka Consumer (writes to kafka_sandbox/sandbox_stream.duckdb):
```powershell  
.\.venv\Scripts\Activate.ps1
python kafka_sandbox/consumer.py
```
- Terminal 2 — Start the Interactive Kafka Producer (streams 25 orders per prompt):
```powershell  
.\.venv\Scripts\Activate.ps1
python kafka_sandbox/producer.py
```
- Inspect streamed records in DuckDB (after stopping the consumer with Ctrl + C):
```powershell  
python kafka_sandbox/view_stream.py
```
- Tear down the Kafka container cleanly:
```powershell  
docker compose -f kafka_sandbox/docker-compose.yml down
```
**Section 4: Generate Relationally Consistent Sample CSVs for Microsoft Fabric**
To replicate the Medallion Star Schema on Microsoft Fabric trial capacity without foreign-key mismatches:
```powershell  
.\.venv\Scripts\Activate.ps1
python include/py_scripts/create_fabric_sample.py
```
Creates include/data/fabric_sample/ containing 5,000 sampled orders and matching records across all 7 related tables (order_items, order_payments, order_reviews, customers, products, sellers, geolocation).

