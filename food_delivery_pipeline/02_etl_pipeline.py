"""
02_etl_pipeline.py
Full ETL pipeline for the Food Delivery Analytics project.

EXTRACT  - Read all 5 CSVs from data/raw/
TRANSFORM- Clean nulls, remove duplicates, derive columns, merge datasets
LOAD     - Star schema into SQLite (data/warehouse/food_delivery.db)
QUALITY  - Data quality report (reports/data_quality_report.txt)
"""

import os
import sqlite3
import logging
import pandas as pd
import numpy as np
from datetime import datetime

os.makedirs("logs", exist_ok=True)
os.makedirs("data/processed", exist_ok=True)
os.makedirs("data/warehouse", exist_ok=True)
os.makedirs("reports", exist_ok=True)

logging.basicConfig(
    filename="logs/pipeline.log",
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)


# EXTRACT
def extract():
    """Read all raw CSV files."""
    logger.info("EXTRACT phase started.")
    dfs = {}
    sources = {
        "restaurants": "data/raw/restaurants.csv",
        "customers": "data/raw/customers.csv",
        "riders": "data/raw/riders.csv",
        "orders": "data/raw/orders.csv",
        "reviews": "data/raw/reviews.csv",
    }
    for name, path in sources.items():
        if os.path.exists(path):
            dfs[name] = pd.read_csv(path)
            logger.info(f"  Loaded {name}: shape={dfs[name].shape}, dtypes=\n{dfs[name].dtypes.to_string()}")
            print(f"    {name}: {dfs[name].shape[0]:,} rows x {dfs[name].shape[1]} cols")
        else:
            logger.error(f"  File not found: {path}")
            print(f"    {name}: FILE NOT FOUND ({path})")
    return dfs


# DATA QUALITY REPORT
def run_data_quality(dfs: dict) -> dict:
    """Run validation checks: nulls, duplicates, IQR outliers."""
    logger.info("DATA QUALITY checks started.")
    report = {}

    for name, df in dfs.items():
        issues = {}

        null_counts = df.isnull().sum()
        if null_counts.any():
            issues["null_counts"] = null_counts[null_counts > 0].to_dict()

        dupes = df.duplicated().sum()
        if dupes:
            issues["duplicate_rows"] = int(dupes)

        for col in df.select_dtypes(include=[np.number]).columns:
            series = df[col].dropna()
            if len(series) < 10:
                continue
            Q1 = series.quantile(0.25)
            Q3 = series.quantile(0.75)
            IQR = Q3 - Q1
            if IQR == 0:
                continue
            outliers = ((series < Q1 - 3 * IQR) | (series > Q3 + 3 * IQR)).sum()
            if outliers > 0:
                issues.setdefault("outliers_3xIQR", {})[col] = int(outliers)

        report[name] = issues
        logger.info(f"  {name}: {len(issues)} issue categories found")

    with open("reports/data_quality_report.txt", "w", encoding="utf-8") as f:
        f.write("=" * 60 + "\n")
        f.write("     DATA QUALITY REPORT\n")
        f.write(f"     Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        f.write("=" * 60 + "\n\n")
        for dataset, issues in report.items():
            f.write(f"[{dataset.upper()}]\n")
            if not issues:
                f.write("  No issues found.\n")
            else:
                for category, detail in issues.items():
                    f.write(f"  {category}:\n")
                    if isinstance(detail, dict):
                        for k, v in detail.items():
                            f.write(f"    - {k}: {v}\n")
                    else:
                        f.write(f"    {detail}\n")
            f.write("\n")

    print("    Data quality report saved -> reports/data_quality_report.txt")
    return report


# TRANSFORM
def transform(dfs: dict) -> dict:
    """Clean, enrich, and merge datasets."""
    logger.info("TRANSFORM phase started.")
    cleaned = {}

    # Restaurants
    df_r = dfs["restaurants"].copy()
    df_r = df_r.drop_duplicates(subset=["restaurant_id"])
    cleaned["restaurants"] = df_r
    logger.info(f"  Restaurants cleaned: {df_r.shape}")

    # Customers
    df_c = dfs["customers"].copy()
    df_c["age"] = df_c["age"].fillna(df_c["age"].median())
    df_c["phone"] = df_c["phone"].astype(object).fillna("UNKNOWN")
    df_c = df_c.drop_duplicates(subset=["customer_id"])
    df_c["join_date"] = pd.to_datetime(df_c["join_date"])
    cleaned["customers"] = df_c
    logger.info(f"  Customers cleaned: {df_c.shape}")

    # Riders
    df_rd = dfs["riders"].copy()
    df_rd = df_rd.drop_duplicates(subset=["rider_id"])
    df_rd["join_date"] = pd.to_datetime(df_rd["join_date"])
    cleaned["riders"] = df_rd
    logger.info(f"  Riders cleaned: {df_rd.shape}")

    # Orders
    df_o = dfs["orders"].copy()

    before_dedup = len(df_o)
    df_o = df_o.drop_duplicates()
    after_dedup = len(df_o)
    logger.info(f"  Orders dedup: {before_dedup} -> {after_dedup} (removed {before_dedup - after_dedup})")

    df_o["order_date"] = pd.to_datetime(df_o["order_date"])

    # Fill null delivery_time_mins with city-wise median
    df_o = df_o.merge(
        df_r[["restaurant_id", "city", "cuisine_type"]],
        on="restaurant_id", how="left"
    )
    city_median_dt = df_o.groupby("city")["delivery_time_mins"].transform("median")
    df_o["delivery_time_mins"] = df_o["delivery_time_mins"].fillna(city_median_dt)

    df_o["delivery_time_mins"] = df_o["delivery_time_mins"].clip(upper=120)

    # Derive columns
    df_o["order_hour"] = df_o["order_time"].apply(lambda t: int(str(t).split(":")[0]))
    df_o["order_day_of_week"] = df_o["order_date"].dt.dayofweek
    df_o["is_weekend"] = df_o["order_day_of_week"].isin([5, 6])
    df_o["is_peak_hour"] = df_o["order_hour"].apply(
        lambda h: True if (12 <= h <= 14) or (19 <= h <= 22) else False
    )
    df_o["net_revenue"] = df_o["total_amount"] - df_o["discount_applied"]

    cleaned["orders"] = df_o

    df_o.to_csv("data/processed/master_orders.csv", index=False)
    logger.info(f"  Master orders saved: {df_o.shape}")

    # Daily revenue aggregation
    daily = df_o.groupby(df_o["order_date"].dt.date)["net_revenue"].sum().reset_index()
    daily.columns = ["order_date", "net_revenue"]
    daily.to_csv("data/processed/daily_revenue.csv", index=False)
    logger.info(f"  Daily revenue saved: {daily.shape}")

    # Reviews
    df_rev = dfs["reviews"].copy()
    df_rev = df_rev.drop_duplicates(subset=["review_id"])
    cleaned["reviews"] = df_rev
    logger.info(f"  Reviews cleaned: {df_rev.shape}")

    print(f"    Orders cleaned: {len(df_o):,} rows")
    print(f"    master_orders.csv saved -> data/processed/")
    print(f"    daily_revenue.csv saved -> data/processed/")

    return cleaned


# LOAD - Star Schema into SQLite
def load(dfs: dict):
    """Load transformed data into SQLite warehouse with star schema."""
    logger.info("LOAD phase started — building SQLite data warehouse.")
    db_path = "data/warehouse/food_delivery.db"

    if os.path.exists(db_path):
        os.remove(db_path)

    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    cursor.executescript("""
    PRAGMA foreign_keys = ON;

    CREATE TABLE IF NOT EXISTS dim_customers (
        customer_id TEXT PRIMARY KEY,
        name TEXT,
        phone TEXT,
        email TEXT,
        city TEXT,
        age REAL,
        gender TEXT,
        loyalty_tier TEXT,
        join_date TEXT
    );

    CREATE TABLE IF NOT EXISTS dim_restaurants (
        restaurant_id TEXT PRIMARY KEY,
        name TEXT,
        city TEXT,
        cuisine_type TEXT,
        rating REAL,
        avg_delivery_time_mins INTEGER,
        price_for_two INTEGER,
        is_open INTEGER
    );

    CREATE TABLE IF NOT EXISTS dim_riders (
        rider_id TEXT PRIMARY KEY,
        name TEXT,
        phone TEXT,
        city TEXT,
        vehicle_type TEXT,
        rating REAL,
        join_date TEXT,
        is_active INTEGER
    );

    CREATE TABLE IF NOT EXISTS fact_orders (
        order_id TEXT PRIMARY KEY,
        customer_id TEXT,
        restaurant_id TEXT,
        rider_id TEXT,
        order_date TEXT,
        order_time TEXT,
        status TEXT,
        payment_method TEXT,
        total_amount REAL,
        delivery_fee INTEGER,
        discount_applied REAL,
        delivery_time_mins REAL,
        city TEXT,
        cuisine_type TEXT,
        order_hour INTEGER,
        order_day_of_week INTEGER,
        is_weekend INTEGER,
        is_peak_hour INTEGER,
        net_revenue REAL,
        FOREIGN KEY (customer_id) REFERENCES dim_customers(customer_id),
        FOREIGN KEY (restaurant_id) REFERENCES dim_restaurants(restaurant_id),
        FOREIGN KEY (rider_id) REFERENCES dim_riders(rider_id)
    );

    CREATE TABLE IF NOT EXISTS fact_reviews (
        review_id TEXT PRIMARY KEY,
        order_id TEXT,
        customer_id TEXT,
        restaurant_id TEXT,
        food_rating INTEGER,
        delivery_rating INTEGER,
        review_text TEXT,
        FOREIGN KEY (order_id) REFERENCES fact_orders(order_id),
        FOREIGN KEY (customer_id) REFERENCES dim_customers(customer_id),
        FOREIGN KEY (restaurant_id) REFERENCES dim_restaurants(restaurant_id)
    );
    """)

    # Populate dimension tables
    cust = dfs["customers"][["customer_id", "name", "phone", "email",
                              "city", "age", "gender", "loyalty_tier", "join_date"]].copy()
    cust["join_date"] = cust["join_date"].astype(str)
    cust.to_sql("dim_customers", conn, if_exists="replace", index=False)
    logger.info(f"  dim_customers loaded: {len(cust)} rows")

    rest = dfs["restaurants"][["restaurant_id", "name", "city", "cuisine_type",
                                "rating", "avg_delivery_time_mins", "price_for_two", "is_open"]].copy()
    rest["is_open"] = rest["is_open"].astype(int)
    rest.to_sql("dim_restaurants", conn, if_exists="replace", index=False)
    logger.info(f"  dim_restaurants loaded: {len(rest)} rows")

    rid = dfs["riders"][["rider_id", "name", "phone", "city",
                          "vehicle_type", "rating", "join_date", "is_active"]].copy()
    rid["join_date"] = rid["join_date"].astype(str)
    rid["is_active"] = rid["is_active"].astype(int)
    rid.to_sql("dim_riders", conn, if_exists="replace", index=False)
    logger.info(f"  dim_riders loaded: {len(rid)} rows")

    # Populate fact_orders
    orders = dfs["orders"][["order_id", "customer_id", "restaurant_id", "rider_id",
                             "order_date", "order_time", "status", "payment_method",
                             "total_amount", "delivery_fee", "discount_applied",
                             "delivery_time_mins", "city", "cuisine_type",
                             "order_hour", "order_day_of_week", "is_weekend",
                             "is_peak_hour", "net_revenue"]].copy()
    orders["order_date"] = orders["order_date"].astype(str)
    orders["is_weekend"] = orders["is_weekend"].astype(int)
    orders["is_peak_hour"] = orders["is_peak_hour"].astype(int)
    orders.to_sql("fact_orders", conn, if_exists="replace", index=False)
    logger.info(f"  fact_orders loaded: {len(orders)} rows")

    # Populate fact_reviews
    reviews = dfs["reviews"][["review_id", "order_id", "customer_id",
                               "restaurant_id", "food_rating", "delivery_rating",
                               "review_text"]].copy()
    reviews.to_sql("fact_reviews", conn, if_exists="replace", index=False)
    logger.info(f"  fact_reviews loaded: {len(reviews)} rows")

    # Add SQL indexes
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_orders_date ON fact_orders(order_date)")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_orders_city ON fact_orders(city)")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_orders_restaurant ON fact_orders(restaurant_id)")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_orders_status ON fact_orders(status)")
    logger.info("  SQL indexes created on fact_orders")

    conn.commit()
    conn.close()
    logger.info("LOAD phase complete — warehouse built successfully.")
    print(f"    SQLite warehouse ready -> data/warehouse/food_delivery.db")
    print(f"       dim_customers: {len(cust):,} | dim_restaurants: {len(rest):,} | dim_riders: {len(rid):,}")
    print(f"       fact_orders: {len(orders):,} | fact_reviews: {len(reviews):,}")


if __name__ == "__main__":
    os.chdir(os.path.dirname(os.path.abspath(__file__)))

    print("\n" + "=" * 55)
    print("   FOOD DELIVERY ETL PIPELINE")
    print("=" * 55)

    print("\n[1/4] Extracting raw data...")
    raw_data = extract()

    print("\n[2/4] Running data quality checks...")
    quality_report = run_data_quality(raw_data)
    for ds, issues in quality_report.items():
        flag = "OK" if not issues else "WARN"
        print(f"       {flag} {ds}: {len(issues)} issue category(ies)")

    print("\n[3/4] Transforming & cleaning data...")
    clean_data = transform(raw_data)

    print("\n[4/4] Loading into data warehouse...")
    load(clean_data)

    print("\nETL Pipeline complete!")
