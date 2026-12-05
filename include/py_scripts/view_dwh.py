# """view_dwh.py - show every table in the "dwh" schema: row count and 5 sample rows."""
# import duckdb

# con = duckdb.connect("Data/ecommerce.duckdb", read_only=True)
# tables = con.execute(
#     "SELECT table_name FROM information_schema.tables WHERE table_schema = 'dwh' ORDER BY 1"
# ).fetchall()

# for (table,) in tables:
#     rows = con.execute(f"SELECT count(*) FROM dwh.{table}").fetchall()[0][0]
#     print(f"\n=== dwh.{table}  ({rows:,} rows) ===")
#     con.sql(f"SELECT * FROM dwh.{table} LIMIT 5").show(max_width=200)

# con.close()
