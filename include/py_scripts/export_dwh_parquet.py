"""
include/py_scripts/export_dwh_parquet.py
Exports the validated Star Schema tables from DuckDB (`dwh`) to Parquet files
inside `include/data/dwh_parquet/` for Power BI / Tableau interoperability.
"""

from pathlib import Path
import duckdb

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DB_PATH = PROJECT_ROOT / "include" / "data" / "ecommerce.duckdb"
OUTPUT_DIR = PROJECT_ROOT / "include" / "data" / "dwh_parquet"

DWH_TABLES = [
    "fact_order",
    "dim_customer",
    "dim_seller",
    "dim_product",
    "dim_order",
    "dim_date",
]


def export_dwh_to_parquet() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    with duckdb.connect(str(DB_PATH), read_only=True) as con:
        for table in DWH_TABLES:
            out_file = OUTPUT_DIR / f"{table}.parquet"
            row_count = con.execute(f"SELECT COUNT(*) FROM dwh.{table}").fetchone()[0]
            con.execute(
                f"COPY dwh.{table} TO '{out_file.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)"
            )
            size_mb = out_file.stat().st_size / (1024 * 1024)
            print(f"Exported dwh.{table:<14} -> {out_file.name:<22} ({row_count:,} rows, {size_mb:.2f} MB)")


if __name__ == "__main__":
    export_dwh_to_parquet()