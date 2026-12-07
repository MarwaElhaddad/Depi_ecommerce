"""
File: include/py_scripts/create_fabric_sample.py
Purpose: Generates a relationally consistent 5,000-order sample of all 8 raw CSV
         files inside `include/data/fabric_sample/` so foreign keys (`order_id`,
         `customer_id`, `product_id`, `seller_id`, and `zip_code_prefix`) remain
         100% intact for Microsoft Fabric upload.
"""

from pathlib import Path
import pandas as pd

# ==============================================================================
# STEP 1: Configure Input & Output Directories
# ==============================================================================
PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = PROJECT_ROOT / "include" / "data" / "raw_data"
SAMPLE_DIR = PROJECT_ROOT / "include" / "data" / "fabric_sample"
SAMPLE_ORDERS = 5000
RANDOM_SEED = 42


def build_relational_sample() -> None:
    SAMPLE_DIR.mkdir(parents=True, exist_ok=True)
    print(f"Reading raw CSVs from: {RAW_DIR}\n")

    # ==========================================================================
    # STEP 2: Sample Parent `orders.csv` (5,000 Orders)
    # ==========================================================================
    orders_df = pd.read_csv(RAW_DIR / "orders.csv", dtype=str)
    sampled_orders = orders_df.sample(
        n=min(SAMPLE_ORDERS, len(orders_df)), random_state=RANDOM_SEED
    )
    valid_order_ids = set(sampled_orders["order_id"].dropna())
    valid_customer_ids = set(sampled_orders["customer_id"].dropna())

    # ==========================================================================
    # STEP 3: Filter Order-Dependent Tables (`order_items`, `payments`, `reviews`)
    # ==========================================================================
    items_df = pd.read_csv(RAW_DIR / "order_items.csv", dtype=str)
    sampled_items = items_df[items_df["order_id"].isin(valid_order_ids)]

    payments_df = pd.read_csv(RAW_DIR / "order_payments.csv", dtype=str)
    sampled_payments = payments_df[payments_df["order_id"].isin(valid_order_ids)]

    reviews_df = pd.read_csv(RAW_DIR / "order_reviews.csv", dtype=str)
    sampled_reviews = reviews_df[reviews_df["order_id"].isin(valid_order_ids)]

    # Collect valid product_ids and seller_ids referenced by the sampled order items
    valid_product_ids = set(sampled_items["product_id"].dropna())
    valid_seller_ids = set(sampled_items["seller_id"].dropna())

    # ==========================================================================
    # STEP 4: Filter Dimension Source Tables (`customers`, `products`, `sellers`)
    # ==========================================================================
    customers_df = pd.read_csv(RAW_DIR / "customers.csv", dtype=str)
    sampled_customers = customers_df[customers_df["customer_id"].isin(valid_customer_ids)]

    products_df = pd.read_csv(RAW_DIR / "products.csv", dtype=str)
    sampled_products = products_df[products_df["product_id"].isin(valid_product_ids)]

    sellers_df = pd.read_csv(RAW_DIR / "sellers.csv", dtype=str)
    sampled_sellers = sellers_df[sellers_df["seller_id"].isin(valid_seller_ids)]

    # ==========================================================================
    # STEP 5: Filter `geolocation.csv` by Customer & Seller Zip Prefixes
    # ==========================================================================
    geo_df = pd.read_csv(RAW_DIR / "geolocation.csv", dtype=str)
    # Handle either `zip_code_prefix` or `geolocation_zip_code_prefix` column naming
    cust_zip_col = [c for c in sampled_customers.columns if "zip_code_prefix" in c][0]
    sell_zip_col = [c for c in sampled_sellers.columns if "zip_code_prefix" in c][0]
    geo_zip_col = [c for c in geo_df.columns if "zip_code_prefix" in c][0]

    valid_zips = set(sampled_customers[cust_zip_col].dropna()) | set(
        sampled_sellers[sell_zip_col].dropna()
    )
    sampled_geo = geo_df[geo_df[geo_zip_col].isin(valid_zips)]

    # ==========================================================================
    # STEP 6: Export All 8 Matched CSVs to `include/data/fabric_sample/`
    # ==========================================================================
    outputs = {
        "orders.csv": sampled_orders,
        "order_items.csv": sampled_items,
        "order_payments.csv": sampled_payments,
        "order_reviews.csv": sampled_reviews,
        "customers.csv": sampled_customers,
        "products.csv": sampled_products,
        "sellers.csv": sampled_sellers,
        "geolocation.csv": sampled_geo,
    }

    for filename, df in outputs.items():
        out_path = SAMPLE_DIR / filename
        df.to_csv(out_path, index=False)
        size_kb = out_path.stat().st_size / 1024
        print(f"Saved {filename:<20} -> {len(df):>7,} rows ({size_kb:>7.1f} KB)")

    print(f"\nDone! Share the folder `{SAMPLE_DIR}` with your teammate for Fabric upload.")


if __name__ == "__main__":
    build_relational_sample()