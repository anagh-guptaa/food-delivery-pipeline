"""
03_analytics.py
Analytics engine for the Food Delivery Pipeline.

- Connects to data/warehouse/food_delivery.db
- Generates an 8-panel dark-theme dashboard (4x2 grid)
- Computes RFM segmentation, restaurant performance, and more
- Saves analytical CSVs to data/warehouse/
"""

import os
import sqlite3
import pandas as pd
import numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import seaborn as sns
import logging
from datetime import datetime

os.makedirs("logs", exist_ok=True)
os.makedirs("reports", exist_ok=True)
os.makedirs("data/warehouse", exist_ok=True)

logging.basicConfig(
    filename="logs/pipeline.log",
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

plt.rcParams.update({
    "figure.facecolor": "#0f1117",
    "axes.facecolor": "#1a1d2e",
    "axes.edgecolor": "#2d3561",
    "axes.labelcolor": "#e0e0e0",
    "xtick.color": "#aaaaaa",
    "ytick.color": "#aaaaaa",
    "text.color": "#e0e0e0",
    "grid.color": "#2d3561",
    "grid.linewidth": 0.6,
    "font.size": 9,
})
PALETTE = ["#00d4ff", "#7c4dff", "#ff6b6b", "#ffd93d", "#6bcb77", "#ff922b"]


def connect():
    return sqlite3.connect("data/warehouse/food_delivery.db")


# 8-PANEL DASHBOARD
def build_dashboard(conn):
    """Build the 8-panel analytics dashboard."""
    logger.info("Building 8-panel analytics dashboard...")

    fig, axes = plt.subplots(4, 2, figsize=(20, 16), facecolor="#0f1117")
    fig.suptitle("FOOD DELIVERY ANALYTICS DASHBOARD",
                 fontsize=18, fontweight="bold", color="#00d4ff",
                 y=0.98, fontfamily="monospace")
    plt.subplots_adjust(hspace=0.45, wspace=0.35, top=0.93, bottom=0.05,
                        left=0.07, right=0.95)

    # Panel 1: Hourly Order Volume (bar chart)
    ax = axes[0, 0]
    hourly = pd.read_sql_query("""
        SELECT order_hour, COUNT(*) AS order_count
        FROM fact_orders
        GROUP BY order_hour
        ORDER BY order_hour
    """, conn)
    bars = ax.bar(hourly["order_hour"], hourly["order_count"],
                  color="#00d4ff", edgecolor="#0f1117", alpha=0.85)
    ax.axvline(x=12, color="#ff6b6b", linestyle="--", linewidth=1, alpha=0.7)
    ax.axvline(x=19, color="#ffd93d", linestyle="--", linewidth=1, alpha=0.7)
    ax.text(12.3, ax.get_ylim()[1] * 0.9, "Lunch Peak", fontsize=7,
            color="#ff6b6b", style="italic")
    ax.text(19.3, ax.get_ylim()[1] * 0.9, "Dinner Peak", fontsize=7,
            color="#ffd93d", style="italic")
    ax.set_title("Hourly Order Volume", fontsize=11, color="#00d4ff", pad=8)
    ax.set_xlabel("Hour of Day")
    ax.set_ylabel("Orders")
    ax.grid(axis="y", alpha=0.3)

    # Panel 2: City-wise Revenue (horizontal bar)
    ax = axes[0, 1]
    city_rev = pd.read_sql_query("""
        SELECT city, ROUND(SUM(net_revenue), 0) AS revenue
        FROM fact_orders
        WHERE status = 'Delivered'
        GROUP BY city
        ORDER BY revenue DESC
    """, conn)
    colors_city = PALETTE[:len(city_rev)]
    bars = ax.barh(city_rev["city"], city_rev["revenue"],
                   color=colors_city, edgecolor="#0f1117", height=0.6)
    for bar in bars:
        w = bar.get_width()
        ax.text(w * 1.01, bar.get_y() + bar.get_height() / 2,
                f"Rs{w / 1e5:.1f}L", va="center", fontsize=7, color="#e0e0e0")
    ax.set_title("City-wise Revenue (Delivered)", fontsize=11, color="#7c4dff", pad=8)
    ax.set_xlabel("Revenue (Rs)")
    ax.xaxis.set_major_formatter(plt.FuncFormatter(lambda x, _: f"Rs{x / 1e5:.0f}L"))
    ax.grid(axis="x", alpha=0.3)

    # Panel 3: Cuisine Popularity (pie chart, top 6)
    ax = axes[1, 0]
    cuisine = pd.read_sql_query("""
        SELECT cuisine_type, COUNT(*) AS cnt
        FROM fact_orders
        GROUP BY cuisine_type
        ORDER BY cnt DESC
        LIMIT 6
    """, conn)
    wedges, texts, autotexts = ax.pie(
        cuisine["cnt"], labels=cuisine["cuisine_type"],
        autopct="%1.1f%%", colors=PALETTE[:len(cuisine)],
        startangle=140, pctdistance=0.75,
        wedgeprops=dict(edgecolor="#0f1117", linewidth=1.5)
    )
    for t in autotexts:
        t.set_fontsize(7)
        t.set_color("#0f1117")
    for t in texts:
        t.set_fontsize(7)
    ax.set_title("Cuisine Popularity (Top 6)", fontsize=11, color="#ff6b6b", pad=8)

    # Panel 4: Daily Revenue Trend (line + 7-day rolling avg)
    ax = axes[1, 1]
    daily = pd.read_csv("data/processed/daily_revenue.csv")
    daily["order_date"] = pd.to_datetime(daily["order_date"])
    daily = daily.sort_values("order_date")
    daily["rolling_7d"] = daily["net_revenue"].rolling(7).mean()
    ax.plot(daily["order_date"], daily["net_revenue"],
            color="#2d3561", linewidth=0.8, alpha=0.6, label="Daily")
    ax.plot(daily["order_date"], daily["rolling_7d"],
            color="#ffd93d", linewidth=2.0, linestyle="--", label="7-Day Avg")
    ax.set_title("Daily Revenue Trend", fontsize=11, color="#ffd93d", pad=8)
    ax.set_ylabel("Revenue (Rs)")
    ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda x, _: f"Rs{x / 1e3:.0f}K"))
    ax.legend(fontsize=7, facecolor="#1a1d2e", edgecolor="#2d3561")
    ax.tick_params(axis="x", rotation=45, labelsize=6)
    ax.grid(axis="y", alpha=0.3)

    # Panel 5: Payment Method Split (donut chart)
    ax = axes[2, 0]
    pay = pd.read_sql_query("""
        SELECT payment_method, COUNT(*) AS cnt
        FROM fact_orders
        GROUP BY payment_method
        ORDER BY cnt DESC
    """, conn)
    wedges, texts, autotexts = ax.pie(
        pay["cnt"], labels=pay["payment_method"],
        autopct="%1.1f%%", colors=PALETTE[:len(pay)],
        startangle=90, pctdistance=0.8,
        wedgeprops=dict(width=0.5, edgecolor="#0f1117", linewidth=1.5)
    )
    for t in autotexts:
        t.set_fontsize(7)
        t.set_color("#e0e0e0")
    for t in texts:
        t.set_fontsize(8)
    ax.set_title("Payment Method Split", fontsize=11, color="#6bcb77", pad=8)

    # Panel 6: Top 10 Restaurants by Revenue (horizontal bar)
    ax = axes[2, 1]
    top_rest = pd.read_sql_query("""
        SELECT r.name, ROUND(SUM(o.net_revenue), 0) AS revenue
        FROM fact_orders o
        JOIN dim_restaurants r ON o.restaurant_id = r.restaurant_id
        WHERE o.status = 'Delivered'
        GROUP BY r.name
        ORDER BY revenue DESC
        LIMIT 10
    """, conn)
    y_pos = range(len(top_rest))
    ax.barh(y_pos, top_rest["revenue"],
            color=PALETTE * 2, edgecolor="#0f1117", height=0.6)
    ax.set_yticks(y_pos)
    ax.set_yticklabels(top_rest["name"], fontsize=6)
    ax.set_title("Top 10 Restaurants by Revenue", fontsize=11, color="#ff922b", pad=8)
    ax.set_xlabel("Revenue (Rs)")
    ax.xaxis.set_major_formatter(plt.FuncFormatter(lambda x, _: f"Rs{x / 1e3:.0f}K"))
    ax.grid(axis="x", alpha=0.3)
    ax.invert_yaxis()

    # Panel 7: Delivery Time Distribution by City (box plot)
    ax = axes[3, 0]
    dt_data = pd.read_sql_query("""
        SELECT city, delivery_time_mins
        FROM fact_orders
        WHERE delivery_time_mins IS NOT NULL
    """, conn)
    cities_sorted = dt_data.groupby("city")["delivery_time_mins"].median().sort_values().index.tolist()
    box_data = [dt_data[dt_data["city"] == c]["delivery_time_mins"].values for c in cities_sorted]
    bp = ax.boxplot(box_data, tick_labels=cities_sorted, patch_artist=True, vert=True,
                    medianprops=dict(color="#ffd93d", linewidth=2),
                    whiskerprops=dict(color="#aaaaaa"),
                    capprops=dict(color="#aaaaaa"),
                    flierprops=dict(marker=".", markersize=2, markerfacecolor="#555"))
    for patch, color in zip(bp["boxes"], PALETTE * 2):
        patch.set_facecolor(color)
        patch.set_alpha(0.7)
        patch.set_edgecolor("#0f1117")
    ax.set_title("Delivery Time by City (mins)", fontsize=11, color="#00d4ff", pad=8)
    ax.set_ylabel("Minutes")
    ax.tick_params(axis="x", rotation=30, labelsize=7)
    ax.grid(axis="y", alpha=0.3)

    # Panel 8: Cancellation Rate by City (bar chart)
    ax = axes[3, 1]
    cancel = pd.read_sql_query("""
        SELECT city,
               ROUND(100.0 * SUM(CASE WHEN status='Cancelled' THEN 1 ELSE 0 END)
                     / COUNT(*), 2) AS cancellation_rate
        FROM fact_orders
        GROUP BY city
        ORDER BY cancellation_rate DESC
    """, conn)
    colors_cancel = ["#ff6b6b" if v > 15 else "#ffd93d" if v > 10 else "#6bcb77"
                     for v in cancel["cancellation_rate"]]
    ax.bar(cancel["city"], cancel["cancellation_rate"],
           color=colors_cancel, edgecolor="#0f1117")
    for i, (_, row) in enumerate(cancel.iterrows()):
        ax.text(i, row["cancellation_rate"] + 0.3, f"{row['cancellation_rate']}%",
                ha="center", fontsize=7, color="#e0e0e0")
    ax.set_title("Cancellation Rate by City (%)", fontsize=11, color="#ff6b6b", pad=8)
    ax.set_ylabel("Cancellation %")
    ax.tick_params(axis="x", rotation=30, labelsize=7)
    ax.grid(axis="y", alpha=0.3)

    plt.savefig("reports/analytics_dashboard.png", dpi=150,
                bbox_inches="tight", facecolor="#0f1117")
    plt.close()
    logger.info("Analytics dashboard saved -> reports/analytics_dashboard.png")
    print("    Dashboard saved -> reports/analytics_dashboard.png")


# RFM SEGMENTATION
def compute_rfm(conn):
    """RFM segmentation: Recency, Frequency, Monetary per customer."""
    logger.info("Computing RFM segmentation...")

    df = pd.read_sql_query("""
        SELECT customer_id, order_date, net_revenue
        FROM fact_orders
        WHERE status = 'Delivered'
    """, conn)
    df["order_date"] = pd.to_datetime(df["order_date"])
    max_date = df["order_date"].max()

    rfm = df.groupby("customer_id").agg(
        recency=("order_date", lambda x: (max_date - x.max()).days),
        frequency=("customer_id", "count"),
        monetary=("net_revenue", "sum")
    ).reset_index()

    rfm["r_score"] = pd.qcut(rfm["recency"], q=4, labels=[4, 3, 2, 1]).astype(int)
    rfm["f_score"] = pd.qcut(rfm["frequency"].rank(method="first"), q=4, labels=[1, 2, 3, 4]).astype(int)
    rfm["m_score"] = pd.qcut(rfm["monetary"].rank(method="first"), q=4, labels=[1, 2, 3, 4]).astype(int)

    def segment(row):
        r, f, m = row["r_score"], row["f_score"], row["m_score"]
        if r >= 3 and f >= 3 and m >= 3:
            return "Champions"
        elif f >= 3:
            return "Loyal"
        elif r <= 2 and f >= 2:
            return "At Risk"
        else:
            return "Lost"

    rfm["segment"] = rfm.apply(segment, axis=1)
    rfm.to_csv("data/warehouse/rfm_segments.csv", index=False)
    logger.info(f"  RFM segments saved: {rfm['segment'].value_counts().to_dict()}")
    print(f"    rfm_segments.csv saved — {len(rfm):,} customers")
    return rfm


# ADDITIONAL ANALYTICS
def compute_additional_analytics(conn):
    """Generate restaurant performance, weekend analysis, monthly revenue."""
    logger.info("Computing additional analytics...")

    rest_perf = pd.read_sql_query("""
        SELECT r.name,
               COUNT(o.order_id) AS total_orders,
               ROUND(AVG(fr.food_rating), 2) AS avg_food_rating,
               ROUND(SUM(o.net_revenue), 2) AS total_revenue,
               ROUND(100.0 * SUM(CASE WHEN o.status='Cancelled' THEN 1 ELSE 0 END)
                     / COUNT(o.order_id), 2) AS cancellation_rate
        FROM fact_orders o
        JOIN dim_restaurants r ON o.restaurant_id = r.restaurant_id
        LEFT JOIN fact_reviews fr ON o.order_id = fr.order_id
        GROUP BY r.name
        ORDER BY total_revenue DESC
    """, conn)
    rest_perf.to_csv("data/warehouse/restaurant_performance.csv", index=False)
    print(f"    restaurant_performance.csv saved — {len(rest_perf)} restaurants")

    weekend = pd.read_sql_query("""
        SELECT
            CASE WHEN is_weekend = 1 THEN 'Weekend' ELSE 'Weekday' END AS day_type,
            ROUND(AVG(net_revenue), 2) AS avg_revenue,
            COUNT(*) AS order_count
        FROM fact_orders
        GROUP BY is_weekend
    """, conn)
    weekend.to_csv("data/warehouse/weekend_analysis.csv", index=False)
    print(f"    weekend_analysis.csv saved")

    monthly = pd.read_sql_query("""
        SELECT SUBSTR(order_date, 1, 7) AS year_month,
               ROUND(SUM(net_revenue), 2) AS total_revenue,
               COUNT(*) AS order_count
        FROM fact_orders
        GROUP BY SUBSTR(order_date, 1, 7)
        ORDER BY year_month
    """, conn)
    monthly.to_csv("data/warehouse/monthly_revenue.csv", index=False)
    print(f"    monthly_revenue.csv saved — {len(monthly)} months")

    logger.info("Additional analytics complete.")


if __name__ == "__main__":
    os.chdir(os.path.dirname(os.path.abspath(__file__)))

    print("\n" + "=" * 55)
    print("   FOOD DELIVERY ANALYTICS ENGINE")
    print("=" * 55)

    conn = connect()

    print("\n[1/4] Building 8-panel dashboard...")
    build_dashboard(conn)

    print("\n[2/4] Computing RFM segmentation...")
    rfm = compute_rfm(conn)
    print(f"       Segments: {rfm['segment'].value_counts().to_dict()}")

    print("\n[3/4] Computing additional analytics...")
    compute_additional_analytics(conn)

    print("\n[4/4] Summary KPIs...")
    kpis = pd.read_sql_query("""
        SELECT COUNT(DISTINCT order_id) AS total_orders,
               COUNT(DISTINCT customer_id) AS unique_customers,
               ROUND(SUM(net_revenue), 2) AS total_revenue,
               ROUND(AVG(net_revenue), 2) AS avg_order_value,
               SUM(CASE WHEN status='Delivered' THEN 1 ELSE 0 END) AS delivered,
               SUM(CASE WHEN status='Cancelled' THEN 1 ELSE 0 END) AS cancelled
        FROM fact_orders
    """, conn).iloc[0]
    print(f"       Total Orders: {int(kpis['total_orders']):,}")
    print(f"       Total Revenue: Rs{kpis['total_revenue']:,.2f}")
    print(f"       Avg Order Value: Rs{kpis['avg_order_value']:,.2f}")
    print(f"       Delivered: {int(kpis['delivered']):,}")
    print(f"       Cancelled: {int(kpis['cancelled']):,}")

    conn.close()
    print("\nAnalytics complete!")
