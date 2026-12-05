"""view_ods.py - show every table in the "ods" schema: row count and 5 sample rows."""
import duckdb

con = duckdb.connect("Data/ecommerce.duckdb", read_only=True)
tables = con.execute(
    "SELECT table_name FROM information_schema.tables WHERE table_schema = 'ods' ORDER BY 1"
).fetchall()
print(f"Found {len(tables)} tables in ods schema: {[t[0] for t in tables]}")


for (table,) in tables:
    rows = con.execute(f"SELECT count(*) FROM ods.{table}").fetchall()[0][0]
    print(f"\n=== ods.{table}  ({rows:,} rows) ===")
    con.sql(f"SELECT * FROM ods.{table} LIMIT 5").show(max_width=200)

con.close()
