"""
File: kafka_sandbox/consumer.py
Purpose: Subscribes to the `ecommerce_orders` Kafka topic, deserializes incoming
         JSON order events in real time, and lands them into an isolated Bronze
         table inside `kafka_sandbox/sandbox_stream.duckdb`.
"""

import json
from pathlib import Path
import duckdb
from confluent_kafka import Consumer

# ==============================================================================
# STEP 1: Configure Isolated DuckDB Streaming Landing Table
# ==============================================================================
# Keep the sandbox database completely separate from `include/data/ecommerce.duckdb`
SANDBOX_DB = Path(__file__).resolve().parent / "sandbox_stream.duckdb"
TOPIC = "ecommerce_orders"

con = duckdb.connect(str(SANDBOX_DB))

# Create a Bronze-style raw landing table that also captures Kafka metadata
# (`kafka_partition` and `kafka_offset`) for traceability and replay auditing
con.execute("""
    CREATE TABLE IF NOT EXISTS ods_orders_stream (
        order_id VARCHAR,
        customer_id VARCHAR,
        order_status VARCHAR,
        order_purchase_timestamp VARCHAR,
        kafka_partition INTEGER,
        kafka_offset BIGINT
    )
""")

# ==============================================================================
# STEP 2: Initialize & Subscribe the Kafka Consumer
# ==============================================================================
consumer = Consumer({
    # Address of the local Kafka broker
    "bootstrap.servers": "localhost:9092",
    # Consumer group ID tracks which offsets have already been read
    "group.id": "depi-sandbox-consumer",
    # If no prior offset exists for this group, start reading from the very first message
    "auto.offset.reset": "earliest",
})

# Subscribe to the target topic
consumer.subscribe([TOPIC])


# ==============================================================================
# STEP 3: Continuously Poll Kafka & Persist Events into DuckDB
# ==============================================================================
def consume_order_events() -> None:
    print(f"Listening for live order events on topic '{TOPIC}'... (Press Ctrl+C to stop)\n")

    try:
        while True:
            # Wait up to 1.0 second for a new message from the broker
            msg = consumer.poll(timeout=1.0)

            # No message arrived within the 1-second poll window; loop again
            if msg is None:
                continue

            # Handle partition EOF notifications or transient broker errors
            if msg.error():
                print(f"[CONSUMER ERROR] {msg.error()}")
                continue

            # Decode UTF-8 JSON bytes back into a Python dictionary
            record = json.loads(msg.value().decode("utf-8"))

            # Insert the raw event + Kafka partition/offset metadata into DuckDB
            con.execute(
                "INSERT INTO ods_orders_stream VALUES (?, ?, ?, ?, ?, ?)",
                [
                    record.get("order_id"),
                    record.get("customer_id"),
                    record.get("order_status"),
                    record.get("order_purchase_timestamp"),
                    msg.partition(),
                    msg.offset(),
                ],
            )

            # Query total accumulated rows to show live ingestion progress
            total_rows = con.execute("SELECT COUNT(*) FROM ods_orders_stream").fetchone()[0]
            print(
                f"[CONSUMER] Stored order_id={record.get('order_id', '')[:12]}... | "
                f"status={record.get('order_status')} | offset={msg.offset()} | "
                f"Total rows in sandbox DuckDB: {total_rows}"
            )

    except KeyboardInterrupt:
        # Gracefully handle Ctrl+C when stopping the live demo
        print("\nInterrupt received — shutting down consumer cleanly...")

    finally:
        # ======================================================================
        # STEP 4: Commit Final Offsets & Close Connections Safely
        # ======================================================================
        # Close the Kafka consumer (commits offsets & leaves consumer group cleanly)
        consumer.close()
        # Close DuckDB connection to flush writes and release the file lock
        con.close()
        print("Kafka consumer and sandbox DuckDB connections closed.")


if __name__ == "__main__":
    consume_order_events()