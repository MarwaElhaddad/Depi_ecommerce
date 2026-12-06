"""view_stg.py - show every table in the 'stg' schema: row count and 5 sample rows."""
import os
from pathlib import Path

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = Path(os.getenv("DUCKDB_PATH", PROJECT_ROOT / "data" / "ecommerce.duckdb"))

with duckdb.connect(str(DB_PATH), read_only=True) as con:
    tables = con.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'stg' ORDER BY 1"
    ).fetchall()
    print(f"Found {len(tables)} tables in stg schema: {[t[0] for t in tables]}")

    for (table,) in tables:
        rows = con.execute(f"SELECT count(*) FROM stg.{table}").fetchone()[0]
        print(f"\n=== stg.{table}  ({rows:,} rows) ===")
        sample = con.execute(f"SELECT * FROM stg.{table} LIMIT 5").fetchall()
        cols = [desc[0] for desc in con.description]
        print(" | ".join(cols))
        for r in sample:
            print(" | ".join(str(val) for val in r))