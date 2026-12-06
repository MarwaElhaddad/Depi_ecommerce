"""
dashboard/matplotlib_dashboard.py
Static multi-panel BI dashboard built using only DuckDB, Pandas, and Matplotlib.
Generates `dashboard/depi_ecommerce_dashboard.png` directly from the `dwh` Star Schema.
"""

from pathlib import Path
import duckdb
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.ticker as mtick

# -----------------------------------------------------------------------------
# 1. Connect to DuckDB & Query the Star Schema (Excluding 2026)
# -----------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = PROJECT_ROOT / "include" / "data" / "ecommerce.duckdb"
OUTPUT_PNG = PROJECT_ROOT / "dashboard" / "depi_ecommerce_dashboard.png"

with duckdb.connect(str(DB_PATH), read_only=True) as con:
    # Top-level KPIs
    kpi = con.execute("""
        SELECT
            COUNT(DISTINCT f.order_key)   AS total_orders,
            COUNT(*)                      AS total_items,
            SUM(f.item_price)             AS total_revenue,
            SUM(f.profit_margin)          AS total_profit,
            AVG(o.avg_review_score)       AS avg_review
        FROM dwh.fact_order f
        JOIN dwh.dim_date  d ON f.purchase_date_key = d.date_key
        JOIN dwh.dim_order o ON f.order_key = o.order_key
        WHERE d.year < 2026
    """).df().iloc[0]

    # Chart 1: Monthly Revenue Trend
    trend_df = con.execute("""
        SELECT
            d.year || '-' || LPAD(CAST(d.month AS VARCHAR), 2, '0') AS year_month,
            SUM(f.item_price) / 1e6 AS revenue_millions
        FROM dwh.fact_order f
        JOIN dwh.dim_date d ON f.purchase_date_key = d.date_key
        WHERE d.year < 2026
        GROUP BY 1
        ORDER BY 1
    """).df()

    # Chart 2: Top 10 Product Categories
    cat_df = con.execute("""
        SELECT
            COALESCE(p.category_name, 'Unknown') AS category,
            SUM(f.item_price) / 1e6              AS revenue_millions
        FROM dwh.fact_order  f
        JOIN dwh.dim_product p ON f.product_key = p.product_key
        JOIN dwh.dim_date    d ON f.purchase_date_key = d.date_key
        WHERE d.year < 2026
        GROUP BY 1
        ORDER BY revenue_millions DESC
        LIMIT 10
    """).df().iloc[::-1]  # Reverse so #1 category sits at the top

    # Chart 3: Top 10 Customer States
    state_df = con.execute("""
        SELECT
            COALESCE(c.state, 'Unknown') AS state,
            SUM(f.item_price) / 1e6      AS revenue_millions
        FROM dwh.fact_order   f
        JOIN dwh.dim_customer c ON f.customer_key = c.customer_key
        JOIN dwh.dim_date     d ON f.purchase_date_key = d.date_key
        WHERE d.year < 2026
        GROUP BY 1
        ORDER BY revenue_millions DESC
        LIMIT 10
    """).df()

    # Chart 4: Orders by Status
    status_df = con.execute("""
        SELECT
            COALESCE(o.order_status, 'Unknown') AS status,
            COUNT(DISTINCT f.order_key)         AS order_count
        FROM dwh.fact_order f
        JOIN dwh.dim_order  o ON f.order_key = o.order_key
        JOIN dwh.dim_date   d ON f.purchase_date_key = d.date_key
        WHERE d.year < 2026
        GROUP BY 1
        ORDER BY order_count DESC
    """).df()

# -----------------------------------------------------------------------------
# 2. Build the Matplotlib Dashboard Grid
# -----------------------------------------------------------------------------
plt.style.use("seaborn-v0_8-whitegrid")
fig = plt.figure(figsize=(16, 10.5), dpi=150)
fig.patch.set_facecolor("#F8FAFC")

# Main Dashboard Title at top
fig.suptitle(
    "Depi E-Commerce Star Schema Dashboard (DuckDB + Pandas + Matplotlib)",
    fontsize=16,
    fontweight="bold",
    y=0.965,
)

# KPI Banner positioned cleanly below the main title and above the charts
kpi_summary = (
    f"Total Orders: {int(kpi['total_orders']):,}   |   "
    f"Items Sold: {int(kpi['total_items']):,}   |   "
    f"Product Revenue: ${kpi['total_revenue']:,.0f}   |   "
    f"Total Profit: ${kpi['total_profit']:,.0f}   |   "
    f"Avg Review: {kpi['avg_review']:.2f} / 5.0"
)
fig.text(
    0.5, 0.905, kpi_summary,
    ha="center", va="center", fontsize=10.5, fontweight="bold",
    parse_math=False,
    bbox=dict(boxstyle="round,pad=0.55", facecolor="#E0F2FE", edgecolor="#0284C7")
)

# Lower `top` to 0.81 so the charts and their titles sit cleanly below the KPI box
gs = fig.add_gridspec(2, 2, top=0.81, bottom=0.07, left=0.11, right=0.96, hspace=0.42, wspace=0.22)

# Panel 1: Monthly Revenue Line Chart
ax1 = fig.add_subplot(gs[0, 0])
ax1.plot(trend_df["year_month"], trend_df["revenue_millions"], marker="o", markersize=4, color="#2563EB", linewidth=2)
ax1.set_title("Monthly Product Revenue ($M)", fontweight="bold", pad=10)
ax1.set_ylabel("Revenue ($ Millions)", fontsize=9.5)
ax1.yaxis.set_major_formatter(mtick.StrMethodFormatter("${x:,.0f}M"))
ax1.tick_params(axis="y", labelsize=9)
ax1.tick_params(axis="x", rotation=45, labelsize=8)
ax1.grid(axis="x", visible=False)  # Remove dense vertical gridlines
for idx, label in enumerate(ax1.xaxis.get_ticklabels()):
    if idx % 3 != 0:
        label.set_visible(False)

# Panel 2: Top 10 Product Categories Horizontal Bar Chart
ax2 = fig.add_subplot(gs[0, 1])
ax2.barh(cat_df["category"], cat_df["revenue_millions"], color="#0D9488")
ax2.set_title("Top 10 Product Categories ($M)", fontweight="bold", pad=10)
ax2.set_xlabel("Revenue ($ Millions)", fontsize=9.5)
ax2.xaxis.set_major_formatter(mtick.StrMethodFormatter("${x:,.0f}M"))
ax2.tick_params(axis="x", labelsize=8.5)  # Smaller, clean x-axis tick numbers
ax2.tick_params(axis="y", labelsize=9.5)
ax2.grid(axis="y", visible=False)

# Panel 3: Top 10 Customer States Bar Chart
ax3 = fig.add_subplot(gs[1, 0])
ax3.bar(state_df["state"], state_df["revenue_millions"], color="#4F46E5")
ax3.set_title("Top 10 Customer States ($M)", fontweight="bold", pad=10)
ax3.set_ylabel("Revenue ($ Millions)", fontsize=9.5)
ax3.yaxis.set_major_formatter(mtick.StrMethodFormatter("${x:,.0f}M"))
ax3.tick_params(axis="both", labelsize=9)
ax3.grid(axis="x", visible=False)

# Panel 4: Orders by Status Donut Chart
ax4 = fig.add_subplot(gs[1, 1])
ax4.pie(
    status_df["order_count"],
    labels=status_df["status"],
    autopct="%1.1f%%",
    startangle=140,
    pctdistance=0.78,
    textprops={"fontsize": 9.5},
    wedgeprops=dict(width=0.45, edgecolor="white"),
)
ax4.set_title("Orders by Status", fontweight="bold", pad=10)

# Save and display
fig.savefig(OUTPUT_PNG, dpi=150)
print(f"Saved static dashboard image to: {OUTPUT_PNG}")
plt.show()