"""
File: kafka_sandbox/view_stream.py
Purpose: Safely inspects the streamed order events stored in `sandbox_stream.duckdb`
         (the isolated Kafka Bronze landing table) without modifying data or
         blocking active writers.
"""

from pathlib import Path
import duckdb

# ==============================================================================
# STEP 1: Locate the Isolated Sandbox DuckDB File
# ==============================================================================
# Build a deterministic path to `kafka_sandbox/sandbox_stream.duckdb` relative
# to this script's location so it works from any terminal directory
SANDBOX_DB = Path(__file__).resolve().parent / "sandbox_stream.duckdb"


# ==============================================================================
# STEP 2: Query Row Counts & Latest Streamed Records (Read-Only)
# ==============================================================================
def view_streamed_orders() -> None:
    # Verify the database exists before attempting to connect
    if not SANDBOX_DB.exists():
        print(f"Sandbox database not found at: {SANDBOX_DB}")
        print("Run `python kafka_sandbox/consumer.py` and `producer.py` first.")
        return

    # Open DuckDB with `read_only=True` as a defensive best practice so we never
    # alter the Bronze landing data or create unnecessary write locks
    with duckdb.connect(str(SANDBOX_DB), read_only=True) as con:
        # Count total events ingested from the `ecommerce_orders` Kafka topic
        total_rows = con.execute("SELECT COUNT(*) FROM ods_orders_stream").fetchone()[0]
        print(f"=== sandbox_stream.duckdb | ods_orders_stream ({total_rows} total rows) ===\n")

        # Fetch the 10 most recently ingested events ordered by Kafka offset
        # and render them as a formatted Pandas DataFrame in the console
        latest_df = con.execute("""
            SELECT
                order_id,
                customer_id,
                order_status,
                order_purchase_timestamp,
                kafka_partition,
                kafka_offset
            FROM ods_orders_stream
            ORDER BY kafka_offset DESC
            LIMIT 10
        """).df()

        print(latest_df.to_string(index=False))


if __name__ == "__main__":
    view_streamed_orders()