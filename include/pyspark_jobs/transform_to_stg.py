"""
transform_to_stg.py  -  STEP 2: Transform.   DuckDB "ods"  ->  Spark  ->  DuckDB "stg"

    python pyspark_jobs/transform_to_stg.py          (run from the project root, or from Airflow)

For every table:
    1. read it from DuckDB (ods)
    2. apply the schema  (every column gets its real data type)
    3. clean it          (remove rows that cannot be used)
    4. give it ONE key column
    5. load it into DuckDB (stg)

"stg" is the clean, typed copy of the data. dbt reads it as its source.

DuckDB <-> Spark travel as Arrow tables (needs the "pyarrow" package).
The DuckDB file is opened only for a moment (read, or write) and closed again,
because only one process may write to a DuckDB file at a time.
"""
import os
from pathlib import Path

import duckdb
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from schemas import SCHEMAS

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB = str(Path(os.getenv("DUCKDB_PATH", PROJECT_ROOT / "Data" / "ecommerce.duckdb")))

spark = (
    SparkSession.builder.appName("transform_to_stg")
    .master("local[*]")
    .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "4g"))
    .config("spark.driver.maxResultSize", "2g")
    .config("spark.sql.shuffle.partitions", "8")       # small data: 8 partitions, not 200
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


# ============================================================================ helpers
def read_ods(table):
    """DuckDB -> Spark. The table travels as an Arrow table (a format both tools understand)."""
    with duckdb.connect(DB, read_only=True) as con:
        arrow_table = con.sql(f"SELECT * FROM ods.{table}").to_arrow_table()
    print(f"  read  ods.{table:<15} {arrow_table.num_rows:>10,} rows")
    return spark.createDataFrame(arrow_table)


def apply_schema(df, table):
    """Check that the table has exactly the columns of its schema, then give each column its type."""
    schema = SCHEMAS[table]
    expected = [field.name for field in schema.fields]
    missing = [c for c in expected if c not in df.columns]
    extra = [c for c in df.columns if c not in expected]
    if missing or extra:
        raise ValueError(f"{table}: schema does not match the raw file. "
                         f"Missing columns: {missing}. Columns not in the schema: {extra}. "
                         f"Fix pyspark_jobs/schemas.py")

    typed_columns = []
    for field in schema.fields:
        text = F.trim(F.col(field.name))                       # remove spaces around the value
        text = F.when(text == "", None).otherwise(text)        # empty text -> NULL
        typed_columns.append(text.try_cast(field.dataType).alias(field.name))   # NULL if it cannot be converted
    return df.select(typed_columns)


def clean_key(df, key):
    """A key must exist and must not repeat: drop rows with a NULL key or a repeated key."""
    return df.dropna(subset=[key]).dropDuplicates([key])


def keep_rows_with_parent(child, parent, key, child_name, parent_name):
    """Remove ORPHANS: child rows whose key does not exist in the parent table."""
    parent_keys = parent.select(key).distinct()
    orphans = child.join(parent_keys, key, "left_anti").count()     # rows WITHOUT a parent
    print(f"  {child_name:<15} rows whose {key} is not in {parent_name}: {orphans:,}")
    kept = child.join(parent_keys, key, "left_semi")                # rows WITH a parent
    return kept.select(child.columns)                               # same column order as before


def add_key(df, key_name, order_by):
    """Add ONE key column: a running number 1, 2, 3 ... (one number per row)."""
    numbered = df.withColumn(key_name, F.row_number().over(Window.orderBy(*order_by)))
    return numbered.select(key_name, *df.columns)                   # key first, then the original columns


def write_stg(df, table):
    """Spark -> DuckDB. Replaces the table stg.<table>."""
    arrow_table = df.toArrow()
    with duckdb.connect(DB) as con:
        con.execute("CREATE SCHEMA IF NOT EXISTS stg")
        con.register("arrow_view", arrow_table)                     # name the Arrow table for SQL
        con.execute(f"CREATE OR REPLACE TABLE stg.{table} AS SELECT * FROM arrow_view")
        con.unregister("arrow_view")
    print(f"  wrote stg.{table:<15} {arrow_table.num_rows:>10,} rows")


def main():
    print(f"Database: {DB}")

    # ======================================================================== 1. read + schema
    print("\n1) READ FROM ods AND APPLY THE SCHEMA")
    orders = apply_schema(read_ods("orders"), "orders")
    order_items = apply_schema(read_ods("order_items"), "order_items")
    order_payments = apply_schema(read_ods("order_payments"), "order_payments")
    order_reviews = apply_schema(read_ods("order_reviews"), "order_reviews")
    products = apply_schema(read_ods("products"), "products")
    sellers = apply_schema(read_ods("sellers"), "sellers")
    customers = apply_schema(read_ods("customers"), "customers")
    geolocation = apply_schema(read_ods("geolocation"), "geolocation")

    # ======================================================================== 2. clean
    print("\n2) CLEAN")

    # --- tables that already have ONE id column
    orders = orders.withColumn("order_status", F.lower("order_status"))
    orders = orders.filter(F.col("order_purchase_timestamp").isNotNull())      # an order needs a date
    orders = clean_key(orders, "order_id")

    order_reviews = order_reviews.filter(F.col("review_score").between(1, 5))  # scores are 1 to 5
    order_reviews = clean_key(order_reviews, "review_id")

    products = clean_key(products, "product_id")

    sellers = sellers.withColumn("seller_state", F.upper("seller_state"))
    sellers = clean_key(sellers, "seller_id")

    customers = customers.withColumn("customer_state", F.upper("customer_state"))
    customers = clean_key(customers, "customer_id")

    # --- tables with NO id column of their own (they get one in part 4)
    order_items = order_items.dropna(subset=["order_id", "order_item_id"])
    order_items = order_items.filter((F.col("price") > 0) & (F.col("freight_value") >= 0))
    order_items = order_items.dropDuplicates(["order_id", "order_item_id"])    # the same line twice

    order_payments = order_payments.dropna(subset=["order_id", "payment_sequential"])
    order_payments = order_payments.withColumn("payment_type", F.lower("payment_type"))
    order_payments = order_payments.filter(F.col("payment_value") >= 0)
    order_payments = order_payments.dropDuplicates(["order_id", "payment_sequential"])   # the same payment twice

    geolocation = geolocation.dropna(subset=["zip_code_prefix"]).dropDuplicates()        # identical rows

    # ======================================================================== 3. links between tables
    print("\n3) CHECK THE LINKS BETWEEN TABLES (parent first, then its children)")
    orders = keep_rows_with_parent(orders, customers, "customer_id", "orders", "customers")
    order_items = keep_rows_with_parent(order_items, orders, "order_id", "order_items", "orders")
    order_payments = keep_rows_with_parent(order_payments, orders, "order_id", "order_payments", "orders")
    order_reviews = keep_rows_with_parent(order_reviews, orders, "order_id", "order_reviews", "orders")
    order_items = keep_rows_with_parent(order_items, products, "product_id", "order_items", "products")
    order_items = keep_rows_with_parent(order_items, sellers, "seller_id", "order_items", "sellers")

    # ======================================================================== 4. one key column per table
    # order_items and order_payments have no single id in the raw data, so we create one.
    print("\n4) ADD ONE KEY COLUMN TO order_items AND order_payments")
    order_items = add_key(order_items, "order_item_key", ["order_id", "order_item_id"])
    order_payments = add_key(order_payments, "payment_key", ["order_id", "payment_sequential"])

    # ======================================================================== 5. load to stg
    print("\n5) LOAD INTO stg")
    write_stg(orders, "orders")
    write_stg(order_items, "order_items")
    write_stg(order_payments, "order_payments")
    write_stg(order_reviews, "order_reviews")
    write_stg(products, "products")
    write_stg(sellers, "sellers")
    write_stg(customers, "customers")
    write_stg(geolocation, "geolocation")

    print("\n---- STG load complete ----")


if __name__ == "__main__":
    try:
        main()
    finally:
        spark.stop()          # always stop the JVM, also when a step fails
