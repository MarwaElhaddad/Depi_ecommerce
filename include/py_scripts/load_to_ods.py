"""
load_to_ods.py  -  STEP 1: Extract + Load.   raw CSV files  ->  DuckDB schema "ods"

    python py_scripts/load_to_ods.py          (run from the project root)

ODS = Operational Data Store = an exact copy of the raw files inside the database.
Nothing is cleaned here. Every column is loaded as TEXT, so no value can be lost or
changed by accident. Cleaning is the job of Spark in step 2.
"""
import duckdb
import os
from pathlib import Path

# DB = "Data/ecommerce.duckdb"
# RAW = "Data/raw_data"
# TABLES = ["orders", "order_items", "order_payments", "order_reviews",
#           "products", "sellers", "customers", "geolocation"]

# Ensure the Data directory exists
# os.makedirs("Data", exist_ok=True)
PROJECT_ROOT = Path(__file__).resolve().parent.parent  #Project root: E:\depi\Depi_ecommerce

DB_PATH = PROJECT_ROOT / "data" / "ecommerce.duckdb"
RAW_PATH = PROJECT_ROOT / "data" / "raw_data"

def get_folder_files_dict(folder_path):
    path = Path(folder_path)
    
    # Ensure the path exists and is a directory
    if not path.is_dir():
        raise ValueError(f"The path '{folder_path}' is not a valid directory.")
    
    # Create a dictionary mapping the folder name to a list of its files
    files_dict = {
        "raw_" + file.name.removesuffix(".csv"): RAW_PATH / file.name for file in path.iterdir() if file.is_file()
        }
    return files_dict

tables = get_folder_files_dict(RAW_PATH)



con = None
try:
    con = duckdb.connect(str(DB_PATH))
    con.execute("CREATE SCHEMA IF NOT EXISTS ods")
    for table_name, csv_path in tables.items():

        con.execute(f"""
            CREATE OR REPLACE TABLE ods.{table_name} AS
            SELECT *
            FROM read_csv_auto('{csv_path}', header=True)
        """)

        count = con.execute(
            f"SELECT COUNT(*) FROM ods.{table_name}"
        ).fetchone()[0]

        print(f"Loaded ods.{table_name}: {count} rows")

    # close connection to db after loading all tables
    con.close()
    print("----ODS load complete----")
    print("All tables loaded successfully!")
   

except Exception as e:
    print(f"An error occurred: {e}")

finally:
    if con is not None:
        con.close()
        print("Database connection closed safely.")