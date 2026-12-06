"""
view_dwh.py
Purpose: Inspect every materialized Star Schema table in the DuckDB `dwh` schema
         by printing total row counts and 5 sample rows for verification.
"""

import os
from pathlib import Path

import duckdb

# Resolve path to include/data/ecommerce.duckdb (or override via DUCKDB_PATH env var)
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = Path(os.getenv("DUCKDB_PATH", PROJECT_ROOT / "data" / "ecommerce.duckdb"))

# Connect in read-only mode to avoid write-lock conflicts with DuckDB/dbt
with duckdb.connect(str(DB_PATH), read_only=True) as con:
    # Discover all tables created by dbt in the `dwh` schema
    tables = con.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'dwh' ORDER BY 1"
    ).fetchall()
    print(f"Found {len(tables)} tables in dwh schema: {[t[0] for t in tables]}")

    # Print row count and a 5-row sample preview for each dimension and fact table
    for (table,) in tables:
        rows = con.execute(f"SELECT count(*) FROM dwh.{table}").fetchone()[0]
        print(f"\n=== dwh.{table}  ({rows:,} rows) ===")

        sample = con.execute(f"SELECT * FROM dwh.{table} LIMIT 5").fetchall()
        cols = [desc[0] for desc in con.description]
        print(" | ".join(cols))

        for r in sample:
            print(" | ".join(str(val) for val in r))