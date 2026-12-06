"""
load_to_ods.py  -  STEP 1: Extract + Load.   raw CSV files  ->  DuckDB schema "ods"

    python py_scripts/load_to_ods.py          (run from the project root)

ODS = Operational Data Store = an exact copy of the raw files inside the database.
Nothing is cleaned here. Every column is loaded as TEXT (all_varchar=True), so no
value can be lost or changed by accident. Cleaning is the job of Spark in step 2.
"""
import os
import time
from pathlib import Path

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = Path(os.getenv("DUCKDB_PATH", PROJECT_ROOT / "data" / "ecommerce.duckdb"))
RAW_PATH = Path(os.getenv("RAW_DATA_PATH", PROJECT_ROOT / "data" / "raw_data"))


def get_folder_files_dict(folder_path: Path) -> dict[str, Path]:
    if not folder_path.is_dir():
        raise ValueError(f"The path '{folder_path}' is not a valid directory.")

    # Map clean table name (e.g. "orders") -> CSV file path
    return {
        file.stem: file
        for file in sorted(folder_path.iterdir())
        if file.is_file() and file.suffix.lower() == ".csv"
    }


def connect_with_retry(db_path: Path, retries: int = 5, delay: int = 3):
    for attempt in range(1, retries + 1):
        try:
            return duckdb.connect(str(db_path))
        except duckdb.IOException:
            if attempt == retries:
                raise
            print(f"DuckDB locked (attempt {attempt}/{retries}), retrying in {delay}s...")
            time.sleep(delay)


def main():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    tables = get_folder_files_dict(RAW_PATH)

    if not tables:
        raise FileNotFoundError(f"No CSV files found in '{RAW_PATH}'.")

    print(f"Database: {DB_PATH}")
    print(f"Raw data: {RAW_PATH}\n")

    with connect_with_retry(DB_PATH) as con:
        con.execute("CREATE SCHEMA IF NOT EXISTS ods")
        for table_name, csv_path in tables.items():
            con.execute(f"""
                CREATE OR REPLACE TABLE ods.{table_name} AS
                SELECT *
                FROM read_csv_auto('{csv_path.as_posix()}', header=True, all_varchar=True)
            """)
            count = con.execute(f"SELECT COUNT(*) FROM ods.{table_name}").fetchone()[0]
            print(f"Loaded ods.{table_name:<15} {count:>10,} rows")

    print("\n---- ODS load complete ----")


if __name__ == "__main__":
    main()