"""
dashboard/app.py
Simple, well-commented Streamlit + Plotly dashboard for the Depi_ecommerce Star Schema.
Connects directly to DuckDB (`include/data/ecommerce.duckdb`) in read-only mode.
"""

import os
from pathlib import Path

import duckdb
import plotly.express as px
import streamlit as st


# -----------------------------------------------------------------------------
# 1. Page Setup & Database Path
# -----------------------------------------------------------------------------
st.set_page_config(
    page_title="Depi E-Commerce Analytics",
    page_icon="🛒",
    layout="wide",
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = Path(os.getenv("DUCKDB_PATH", PROJECT_ROOT / "include" / "data" / "ecommerce.duckdb"))


@st.cache_data(ttl=300)
def run_query(sql: str):
    """Run a read-only SQL query against DuckDB and cache the result for 5 minutes."""
    with duckdb.connect(str(DB_PATH), read_only=True) as con:
        return con.execute(sql).df()


# -----------------------------------------------------------------------------
# 2. Header & Safety Check
# -----------------------------------------------------------------------------
st.title("🛒 Depi E-Commerce Star Schema Dashboard")
st.caption("Powered by DuckDB (`dwh` Star Schema), Streamlit, and Plotly")

if not DB_PATH.exists():
    st.error(f"Database not found at `{DB_PATH}`. Run the Airflow ETL pipeline first.")
    st.stop()

# -----------------------------------------------------------------------------
# 3. Sidebar Filters (Purchase Year, Product Category, Customer State)
# -----------------------------------------------------------------------------
st.sidebar.header("🔍 Dashboard Filters")

# Filter 1: Purchase Year (excluding 2026)
years_df = run_query("SELECT DISTINCT year FROM dwh.dim_date WHERE year < 2026 ORDER BY year")
year_options = ["All Years"] + years_df["year"].astype(str).tolist()
selected_year = st.sidebar.selectbox("Purchase Year", year_options)

# Filter 2: Product Category
categories_df = run_query(
    "SELECT DISTINCT COALESCE(category_name, 'Unknown') AS category FROM dwh.dim_product ORDER BY 1"
)
category_options = ["All Categories"] + categories_df["category"].tolist()
selected_category = st.sidebar.selectbox("Product Category", category_options)

# Filter 3: Customer State
states_df = run_query(
    "SELECT DISTINCT COALESCE(state, 'Unknown') AS state FROM dwh.dim_customer ORDER BY 1"
)
state_options = ["All States"] + states_df["state"].tolist()
selected_state = st.sidebar.selectbox("Customer State", state_options)

# Build a combined SQL WHERE clause from all active sidebar filters
conditions = ["d.year < 2026"]  # Always exclude 2026

if selected_year != "All Years":
    conditions.append(f"d.year = {int(selected_year)}")

if selected_category != "All Categories":
    safe_cat = selected_category.replace("'", "''")
    conditions.append(f"COALESCE(p.category_name, 'Unknown') = '{safe_cat}'")

if selected_state != "All States":
    safe_state = selected_state.replace("'", "''")
    conditions.append(f"COALESCE(c.state, 'Unknown') = '{safe_state}'")

where_clause = "WHERE " + " AND ".join(conditions)

# Reusable Star Schema join block so every chart respects all 3 filters
base_joins = f"""
    FROM dwh.fact_order   f
    JOIN dwh.dim_date     d ON f.purchase_date_key = d.date_key
    JOIN dwh.dim_order    o ON f.order_key         = o.order_key
    JOIN dwh.dim_product  p ON f.product_key       = p.product_key
    JOIN dwh.dim_customer c ON f.customer_key      = c.customer_key
    {where_clause}
"""

# -----------------------------------------------------------------------------
# 4. Top-Level KPI Cards
# -----------------------------------------------------------------------------
kpi_sql = f"""
    SELECT
        COUNT(DISTINCT f.order_key)       AS total_orders,
        COUNT(*)                          AS total_items,
        COALESCE(SUM(f.item_price), 0)    AS total_revenue,
        COALESCE(SUM(f.profit_margin), 0) AS total_profit,
        AVG(o.avg_review_score)           AS avg_review
    {base_joins}
"""
kpi = run_query(kpi_sql).iloc[0]

col1, col2, col3, col4, col5 = st.columns(5)
col1.metric("Total Orders", f"{int(kpi['total_orders']):,}")
col2.metric("Items Sold", f"{int(kpi['total_items']):,}")
col3.metric("Product Revenue", f"${kpi['total_revenue']:,.0f}")
col4.metric("Total Profit", f"${kpi['total_profit']:,.0f}")
review_text = f"{kpi['avg_review']:.2f} / 5 ⭐" if kpi["avg_review"] is not None else "N/A"
col5.metric("Avg Review Score", review_text)

st.divider()

# -----------------------------------------------------------------------------
# 5. Row 1 Charts: Monthly Revenue Trend & Top 10 Product Categories
# -----------------------------------------------------------------------------
left_chart, right_chart = st.columns(2)

# Chart A: Monthly Revenue Trend
with left_chart:
    st.subheader("📈 Monthly Product Revenue")
    trend_sql = f"""
        SELECT
            d.year || '-' || LPAD(CAST(d.month AS VARCHAR), 2, '0') AS year_month,
            SUM(f.item_price) AS revenue
        {base_joins}
        GROUP BY 1
        ORDER BY 1
    """
    trend_df = run_query(trend_sql)
    fig_trend = px.line(
        trend_df,
        x="year_month",
        y="revenue",
        markers=True,
        labels={"year_month": "Month", "revenue": "Revenue ($)"},
    )
    st.plotly_chart(fig_trend, use_container_width=True)

# Chart B: Top 10 Product Categories by Revenue
with right_chart:
    st.subheader("🏷️ Top 10 Product Categories")
    cat_sql = f"""
        SELECT
            COALESCE(p.category_name, 'Unknown') AS category,
            SUM(f.item_price)                    AS revenue
        {base_joins}
        GROUP BY 1
        ORDER BY revenue DESC
        LIMIT 10
    """
    cat_df = run_query(cat_sql)
    fig_cat = px.bar(
        cat_df,
        x="revenue",
        y="category",
        orientation="h",
        labels={"revenue": "Revenue ($)", "category": "Category"},
    )
    fig_cat.update_layout(yaxis={"categoryorder": "total ascending"})
    st.plotly_chart(fig_cat, use_container_width=True)

# -----------------------------------------------------------------------------
# 6. Row 2 Charts: Top Customer States & Order Status Breakdown
# -----------------------------------------------------------------------------
bottom_left, bottom_right = st.columns(2)

# Chart C: Top 10 Customer States by Revenue
with bottom_left:
    st.subheader("🗺️ Top 10 Customer States")
    state_sql = f"""
        SELECT
            COALESCE(c.state, 'Unknown') AS state,
            SUM(f.item_price)            AS revenue
        {base_joins}
        GROUP BY 1
        ORDER BY revenue DESC
        LIMIT 10
    """
    state_df = run_query(state_sql)
    fig_state = px.bar(
        state_df,
        x="state",
        y="revenue",
        labels={"state": "Customer State", "revenue": "Revenue ($)"},
    )
    st.plotly_chart(fig_state, use_container_width=True)

# Chart D: Order Status Share
with bottom_right:
    st.subheader("📦 Orders by Status")
    status_sql = f"""
        SELECT
            COALESCE(o.order_status, 'Unknown') AS order_status,
            COUNT(DISTINCT f.order_key)         AS order_count
        {base_joins}
        GROUP BY 1
        ORDER BY order_count DESC
    """
    status_df = run_query(status_sql)
    fig_status = px.pie(
        status_df,
        names="order_status",
        values="order_count",
        hole=0.4,
    )
    st.plotly_chart(fig_status, use_container_width=True)

