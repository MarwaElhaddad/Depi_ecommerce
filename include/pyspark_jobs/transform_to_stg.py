"""
transform_to_stg.py  -  STEP 2: Transform.   DuckDB "ods"  ->  Spark  ->  DuckDB "stg"

Disk-streamed Parquet bridging on both read and write for low-RAM environments.
"""
import gc
import os
import shutil
import tempfile
import time
from pathlib import Path

import duckdb
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from schemas import SCHEMAS

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB = str(Path(os.getenv("DUCKDB_PATH", PROJECT_ROOT / "data" / "ecommerce.duckdb")))
TMP_ROOT = Path(tempfile.mkdtemp(prefix="spark_stg_"))

spark = (
    SparkSession.builder
    .appName("Ecommerce_ODS_to_STG")
    .master("local[1]")
    .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "1536m"))
    .config("spark.driver.maxResultSize", "256m")
    .config("spark.sql.shuffle.partitions", "32")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.memory.fraction", "0.6")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


# ============================================================================ helpers
def connect_with_retry(db_path: str, read_only: bool = False, retries: int = 5, delay: int = 3):
    for attempt in range(1, retries + 1):
        try:
            return duckdb.connect(db_path, read_only=read_only)
        except duckdb.IOException:
            if attempt == retries:
                raise
            print(f"  DuckDB locked (attempt {attempt}/{retries}), retrying in {delay}s...", flush=True)
            time.sleep(delay)


def read_ods(table: str):
    """DuckDB -> temp Parquet -> Spark DataFrame (zero rows held in JVM driver plan)."""
    src_dir = TMP_ROOT / f"ods_{table}"
    src_dir.mkdir(parents=True, exist_ok=True)
    parquet_file = str(src_dir / f"{table}.parquet").replace("\\", "/")

    with connect_with_retry(DB, read_only=True) as con:
        con.execute(f"COPY (SELECT * FROM ods.{table}) TO '{parquet_file}' (FORMAT PARQUET)")
        row_count = con.execute(f"SELECT COUNT(*) FROM ods.{table}").fetchone()[0]

    print(f"  read  ods.{table:<15} {row_count:>10,} rows", flush=True)
    return spark.read.parquet(parquet_file)


def apply_schema(df, table: str):
    """Validate column names and cast each column safely."""
    schema = SCHEMAS[table]
    expected = [field.name for field in schema.fields]
    missing = [c for c in expected if c not in df.columns]
    extra = [c for c in df.columns if c not in expected]
    if missing or extra:
        raise ValueError(
            f"{table}: schema mismatch. Missing: {missing}. Extra: {extra}. Fix schemas.py"
        )

    typed_columns = []
    for field in schema.fields:
        text = F.trim(F.col(field.name))
        text = F.when((text == "") | (F.lower(text).isin("nan", "none", "null")), None).otherwise(text)
        typed_columns.append(text.try_cast(field.dataType).alias(field.name))
    return df.select(typed_columns)


def clean_key(df, key: str):
    """Drop rows with a NULL or duplicate primary key."""
    return df.dropna(subset=[key]).dropDuplicates([key])


def keep_rows_with_parent(child, parent, key: str, broadcast_parent: bool = False):
    """Remove orphan child rows whose foreign key does not exist in the parent table."""
    parent_keys = parent.select(key).distinct()
    if broadcast_parent:
        parent_keys = F.broadcast(parent_keys)
    kept = child.join(parent_keys, key, "left_semi")
    return kept.select(child.columns)


def write_stg(df, table: str, surrogate_key: str | None = None, order_by: list[str] | None = None):
    """Spark -> Parquet (chunked, low-RAM) -> DuckDB stg.<table>."""
    out_dir = TMP_ROOT / f"stg_{table}"
    df.write.mode("overwrite").parquet(str(out_dir))
    parquet_glob = str(out_dir / "*.parquet").replace("\\", "/")

    if surrogate_key and order_by:
        order_clause = ", ".join(order_by)
        select_sql = (
            f"SELECT ROW_NUMBER() OVER (ORDER BY {order_clause}) AS {surrogate_key}, * "
            f"FROM read_parquet('{parquet_glob}')"
        )
    else:
        select_sql = f"SELECT * FROM read_parquet('{parquet_glob}')"

    with connect_with_retry(DB, read_only=False) as con:
        con.execute("CREATE SCHEMA IF NOT EXISTS stg")
        con.execute(f"CREATE OR REPLACE TABLE stg.{table} AS {select_sql}")
        row_count = con.execute(f"SELECT COUNT(*) FROM stg.{table}").fetchone()[0]

    shutil.rmtree(out_dir, ignore_errors=True)
    gc.collect()
    print(f"  wrote stg.{table:<15} {row_count:>10,} rows", flush=True)


def main():
    print(f"Database: {DB}", flush=True)

    # 1. Small/Medium Reference Tables First -> Clean & Write Immediately
    print("\n1) PROCESS REFERENCE TABLES (products, sellers, geolocation, customers)", flush=True)
    products = clean_key(apply_schema(read_ods("products"), "products"), "product_id")
    write_stg(products, "products", surrogate_key="product_key", order_by=["product_id"])

    sellers = (
        clean_key(apply_schema(read_ods("sellers"), "sellers"), "seller_id")
        .withColumn("seller_state", F.upper("seller_state"))
    )
    write_stg(sellers, "sellers", surrogate_key="seller_key", order_by=["seller_id"])

    geolocation = (
        apply_schema(read_ods("geolocation"), "geolocation")
        .dropna(subset=["zip_code_prefix"])
        .withColumn("geolocation_state", F.upper("geolocation_state"))
        .groupBy("zip_code_prefix")
        .agg(
            F.avg("geolocation_lat").alias("geolocation_lat"),
            F.avg("geolocation_lng").alias("geolocation_lng"),
            F.first("geolocation_city", ignorenulls=True).alias("geolocation_city"),
            F.first("geolocation_state", ignorenulls=True).alias("geolocation_state"),
        )
    )
    write_stg(geolocation, "geolocation")

    customers = (
        clean_key(apply_schema(read_ods("customers"), "customers"), "customer_id")
        .withColumn("customer_state", F.upper("customer_state"))
    )
    write_stg(customers, "customers", surrogate_key="customer_key", order_by=["customer_unique_id", "customer_id"])

    # 2. Orders Table (filtered against valid customers)
    print("\n2) PROCESS ORDERS", flush=True)
    orders = (
        apply_schema(read_ods("orders"), "orders")
        .withColumn("order_status", F.lower("order_status"))
        .filter(F.col("order_purchase_timestamp").isNotNull())
    )
    orders = clean_key(orders, "order_id")
    orders = keep_rows_with_parent(orders, customers, "customer_id")
    write_stg(orders, "orders", surrogate_key="order_key", order_by=["order_purchase_timestamp", "order_id"])

    # 3. Order Child Tables (broadcast small lookups + disk-backed Parquet reads)
    print("\n3) PROCESS ORDER_ITEMS, ORDER_PAYMENTS, ORDER_REVIEWS", flush=True)
    order_items = (
        apply_schema(read_ods("order_items"), "order_items")
        .dropna(subset=["order_id", "order_item_id"])
        .filter((F.col("price") > 0) & (F.col("freight_value") >= 0))
        .dropDuplicates(["order_id", "order_item_id"])
    )
    order_items = keep_rows_with_parent(order_items, orders, "order_id")
    order_items = keep_rows_with_parent(order_items, products, "product_id", broadcast_parent=True)
    order_items = keep_rows_with_parent(order_items, sellers, "seller_id", broadcast_parent=True)
    write_stg(order_items, "order_items", surrogate_key="order_item_key", order_by=["order_id", "order_item_id"])

    order_payments = (
        apply_schema(read_ods("order_payments"), "order_payments")
        .dropna(subset=["order_id", "payment_sequential"])
        .withColumn("payment_type", F.lower("payment_type"))
        .filter(F.col("payment_value") >= 0)
        .dropDuplicates(["order_id", "payment_sequential"])
    )
    order_payments = keep_rows_with_parent(order_payments, orders, "order_id")
    write_stg(order_payments, "order_payments", surrogate_key="payment_key", order_by=["order_id", "payment_sequential"])

    order_reviews = (
        apply_schema(read_ods("order_reviews"), "order_reviews")
        .filter(F.col("review_score").between(1, 5))
    )
    order_reviews = clean_key(order_reviews, "review_id")
    order_reviews = keep_rows_with_parent(order_reviews, orders, "order_id")
    write_stg(order_reviews, "order_reviews")

    print("\n---- STG load complete ----", flush=True)


if __name__ == "__main__":
    try:
        main()
    finally:
        spark.stop()
        shutil.rmtree(TMP_ROOT, ignore_errors=True)