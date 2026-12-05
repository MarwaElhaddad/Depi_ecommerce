"""
schemas.py  -  the PySpark schema of every raw table.

Each schema lists EVERY column of the raw CSV file, in the same order, with the
data type the column should have after cleaning.   8 tables, 60 columns.

    StringType        text (IDs, names, categories, zip codes)
    IntegerType       whole numbers
    DoubleType        numbers with decimals (money, coordinates)
    TimestampNTZType  date + time, exactly as written in the file (NTZ = no time zone)

Zip code prefixes are text, not numbers: nobody adds zip codes, and a number
would lose a leading zero ("021" would become 21).
"""
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType, TimestampNTZType)

orders_schema = StructType([
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("order_status", StringType()),
    StructField("order_purchase_timestamp", TimestampNTZType()),
    StructField("order_approved_at", TimestampNTZType()),
    StructField("order_delivered_carrier_date", TimestampNTZType()),
    StructField("order_delivered_customer_date", TimestampNTZType()),
    StructField("order_estimated_delivery_date", TimestampNTZType()),
])

order_items_schema = StructType([
    StructField("order_id", StringType()),
    StructField("order_item_id", IntegerType()),       # line number inside the order: 1, 2, 3 ...
    StructField("product_id", StringType()),
    StructField("seller_id", StringType()),
    StructField("shipping_limit_date", TimestampNTZType()),
    StructField("price", DoubleType()),
    StructField("freight_value", DoubleType()),
    StructField("discount_rate", DoubleType()),
])

order_payments_schema = StructType([
    StructField("order_id", StringType()),
    StructField("payment_sequential", IntegerType()),  # payment number inside the order: 1, 2 ...
    StructField("payment_type", StringType()),
    StructField("payment_installments", IntegerType()),
    StructField("payment_value", DoubleType()),
])

order_reviews_schema = StructType([
    StructField("review_id", StringType()),
    StructField("order_id", StringType()),
    StructField("review_score", IntegerType()),
    StructField("review_comment_title", StringType()),
    StructField("review_comment_message", StringType()),
    StructField("review_creation_date", TimestampNTZType()),
    StructField("review_answer_timestamp", TimestampNTZType()),
])

products_schema = StructType([
    StructField("product_id", StringType()),
    StructField("product_category_name", StringType()),
    StructField("product_name", StringType()),
    StructField("product_brand", StringType()),
    StructField("product_weight_g", IntegerType()),
    StructField("product_length_cm", IntegerType()),
    StructField("product_height_cm", IntegerType()),
    StructField("product_width_cm", IntegerType()),
    StructField("cost", DoubleType()),
    StructField("price", DoubleType()),
])

sellers_schema = StructType([
    StructField("seller_id", StringType()),
    StructField("seller_company_name", StringType()),
    StructField("seller_contact_name", StringType()),
    StructField("seller_contact_gender", StringType()),
    StructField("seller_contact_age", IntegerType()),
    StructField("seller_zip_code_prefix", StringType()),
    StructField("seller_city", StringType()),
    StructField("seller_state", StringType()),
])

customers_schema = StructType([
    StructField("customer_id", StringType()),
    StructField("customer_unique_id", StringType()),
    StructField("customer_name", StringType()),
    StructField("customer_gender", StringType()),
    StructField("customer_age", IntegerType()),
    StructField("customer_zip_code_prefix", StringType()),
    StructField("customer_city", StringType()),
    StructField("customer_state", StringType()),
    StructField("customer_segment", StringType()),
])

geolocation_schema = StructType([
    StructField("zip_code_prefix", StringType()),
    StructField("geolocation_lat", DoubleType()),
    StructField("geolocation_lng", DoubleType()),
    StructField("geolocation_city", StringType()),
    StructField("geolocation_state", StringType()),
])

SCHEMAS = {
    "orders": orders_schema,
    "order_items": order_items_schema,
    "order_payments": order_payments_schema,
    "order_reviews": order_reviews_schema,
    "products": products_schema,
    "sellers": sellers_schema,
    "customers": customers_schema,
    "geolocation": geolocation_schema,
}
