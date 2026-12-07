"""
File: kafka_sandbox/producer.py
Purpose: Simulates a real-time e-commerce checkout service by streaming order records
         from `include/data/raw_data/orders.csv` in interactive batches of 25 events
         into the `ecommerce_orders` Kafka topic.
"""

import csv
import json
import time
from pathlib import Path
from confluent_kafka import Producer

# ==============================================================================
# STEP 1: Resolve File Paths & Topic Settings
# ==============================================================================
PROJECT_ROOT = Path(__file__).resolve().parents[1]
ORDERS_CSV = PROJECT_ROOT / "include" / "data" / "raw_data" / "orders.csv"
TOPIC = "ecommerce_orders"
BATCH_SIZE = 25  # Number of sample orders to stream per interactive prompt

# ==============================================================================
# STEP 2: Initialize the Kafka Producer Client
# ==============================================================================
producer = Producer({"bootstrap.servers": "localhost:9092"})


# ==============================================================================
# STEP 3: Define Asynchronous Delivery Confirmation Callback
# ==============================================================================
def delivery_report(err, msg) -> None:
    """
    Triggered automatically by `producer.poll()` or `producer.flush()` once
    the Kafka broker acknowledges (or rejects) a published message.
    """
    if err is not None:
        print(f"[PRODUCER ERROR] Message delivery failed: {err}")
    else:
        print(
            f"[PRODUCER] Delivered order event -> "
            f"topic='{msg.topic()}' | partition={msg.partition()} | offset={msg.offset()}"
        )


# ==============================================================================
# STEP 4: Stream Orders in Interactive Batches of 25
# ==============================================================================
def stream_interactive_batches() -> None:
    print(f"Reading orders from: {ORDERS_CSV}\n")
    total_sent = 0
    batch_num = 1

    with open(ORDERS_CSV, mode="r", encoding="utf-8") as csv_file:
        reader = csv.DictReader(csv_file)

        while True:
            sent_in_batch = 0

            # Stream up to BATCH_SIZE (25) rows from the current CSV cursor position
            for row in reader:
                payload_bytes = json.dumps(row).encode("utf-8")
                key_bytes = row["order_id"].encode("utf-8")

                producer.produce(
                    topic=TOPIC,
                    key=key_bytes,
                    value=payload_bytes,
                    callback=delivery_report,
                )
                producer.poll(0)

                sent_in_batch += 1
                total_sent += 1
                time.sleep(0.4)  # Simulated real-time arrival

                if sent_in_batch >= BATCH_SIZE:
                    break

            # Flush all messages from this batch before prompting the user
            producer.flush()

            # Stop automatically if we reached the end of orders.csv
            if sent_in_batch == 0:
                print("\nReached the end of orders.csv. No more records to stream.")
                break

            print(
                f"\n--- Batch #{batch_num} complete ({sent_in_batch} orders sent | "
                f"Total streamed: {total_sent}) ---"
            )

            # Prompt the operator whether to send 25 more or stop cleanly
            choice = input("Stream 25 more orders? [y = yes / n = stop]: ").strip().lower()
            if choice not in ("y", "yes", ""):
                print(f"\nStopping producer cleanly. Total events streamed: {total_sent}.")
                break

            batch_num += 1
            print()


if __name__ == "__main__":
    stream_interactive_batches()