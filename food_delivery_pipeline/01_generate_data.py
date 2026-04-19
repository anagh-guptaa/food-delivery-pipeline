"""
01_generate_data.py
Generates 5 synthetic CSV files for the Food Delivery Analytics Pipeline.
Uses Faker (en_IN), NumPy, and Pandas with deterministic seeds.

CSV files generated:
  - restaurants.csv  (300 rows)
  - customers.csv    (1,000 rows)
  - riders.csv       (200 rows)
  - orders.csv       (80,000 rows + 2% duplicates)
  - reviews.csv      (one per Delivered order)
"""

import os
import random
import numpy as np
import pandas as pd
from faker import Faker
from datetime import datetime, timedelta
import logging

os.makedirs("logs", exist_ok=True)
os.makedirs("data/raw", exist_ok=True)

logging.basicConfig(
    filename="logs/pipeline.log",
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

fake = Faker("en_IN")
random.seed(42)
np.random.seed(42)
Faker.seed(42)

CITIES = ["Mumbai", "Delhi", "Bangalore", "Hyderabad", "Chennai", "Pune", "Kolkata"]

CUISINE_TYPES = [
    "North Indian", "South Indian", "Chinese", "Pizza",
    "Biryani", "Fast Food", "Desserts", "Rolls"
]


# GENERATE RESTAURANTS
def generate_restaurants(n=300):
    logger.info(f"Generating {n} restaurant records...")
    restaurants = []
    for i in range(1, n + 1):
        restaurants.append({
            "restaurant_id": f"RST{i:05d}",
            "name": fake.company(),
            "city": random.choice(CITIES),
            "cuisine_type": random.choice(CUISINE_TYPES),
            "rating": round(random.uniform(3.0, 5.0), 1),
            "avg_delivery_time_mins": random.randint(20, 60),
            "price_for_two": random.randrange(150, 1250, 50),
            "is_open": random.choices([True, False], weights=[90, 10])[0],
        })

    df = pd.DataFrame(restaurants)
    df.to_csv("data/raw/restaurants.csv", index=False)
    logger.info(f"restaurants.csv saved — {len(df)} rows")
    print(f"restaurants.csv saved — {len(df)} rows")
    return df


# GENERATE CUSTOMERS
def generate_customers(n=1000):
    logger.info(f"Generating {n} customer records...")
    customers = []
    for i in range(1, n + 1):
        tier = random.choices(
            ["Bronze", "Silver", "Gold"],
            weights=[60, 30, 10]
        )[0]
        customers.append({
            "customer_id": f"CUST{i:05d}",
            "name": fake.name(),
            "phone": fake.phone_number(),
            "email": fake.email(),
            "city": random.choice(CITIES),
            "age": random.randint(18, 65),
            "gender": random.choice(["M", "F", "Other"]),
            "loyalty_tier": tier,
            "join_date": fake.date_between(start_date="-3y", end_date="today"),
        })

    df = pd.DataFrame(customers)
    df.loc[df.sample(frac=0.03, random_state=42).index, "phone"] = None
    df.loc[df.sample(frac=0.02, random_state=43).index, "age"] = None
    df.to_csv("data/raw/customers.csv", index=False)
    logger.info(f"customers.csv saved — {len(df)} rows")
    print(f"customers.csv saved — {len(df)} rows")
    return df


# GENERATE RIDERS
def generate_riders(n=200):
    logger.info(f"Generating {n} rider records...")
    riders = []
    for i in range(1, n + 1):
        vehicle = random.choices(
            ["Bike", "Scooter", "Cycle"],
            weights=[60, 30, 10]
        )[0]
        riders.append({
            "rider_id": f"RDR{i:04d}",
            "name": fake.name(),
            "phone": fake.phone_number(),
            "city": random.choice(CITIES),
            "vehicle_type": vehicle,
            "rating": round(random.uniform(3.5, 5.0), 1),
            "join_date": fake.date_between(start_date="-3y", end_date="today"),
            "is_active": random.choices([True, False], weights=[85, 15])[0],
        })

    df = pd.DataFrame(riders)
    df.to_csv("data/raw/riders.csv", index=False)
    logger.info(f"riders.csv saved — {len(df)} rows")
    print(f"riders.csv saved — {len(df)} rows")
    return df


# GENERATE ORDERS
def generate_orders(restaurants_df, customers_df, riders_df, n=80000):
    logger.info(f"Generating {n} order records...")

    rest_by_city = restaurants_df.groupby("city")["restaurant_id"].apply(list).to_dict()
    cust_by_city = customers_df.groupby("city")["customer_id"].apply(list).to_dict()
    rider_by_city = riders_df.groupby("city")["rider_id"].apply(list).to_dict()

    valid_cities = [c for c in CITIES
                    if c in rest_by_city and c in cust_by_city and c in rider_by_city]

    orders = []
    base_date = datetime.now() - timedelta(days=365)

    for i in range(1, n + 1):
        city = random.choice(valid_cities)
        customer_id = random.choice(cust_by_city[city])
        restaurant_id = random.choice(rest_by_city[city])
        rider_id = random.choice(rider_by_city[city])

        order_date = base_date + timedelta(days=random.randint(0, 364))

        time_bucket = random.choices(["lunch", "dinner", "other"], weights=[30, 40, 30])[0]
        if time_bucket == "lunch":
            hour = random.randint(12, 13)
        elif time_bucket == "dinner":
            hour = random.randint(19, 21)
        else:
            hour = random.randint(6, 23)
        minute = random.randint(0, 59)
        second = random.randint(0, 59)
        order_time = f"{hour:02d}:{minute:02d}:{second:02d}"

        status = random.choices(
            ["Delivered", "Cancelled", "Pending"],
            weights=[75, 15, 10]
        )[0]

        payment = random.choices(
            ["UPI", "Card", "COD"],
            weights=[45, 30, 25]
        )[0]

        total_amount = round(np.random.lognormal(mean=5.86, sigma=0.5), 2)
        total_amount = max(80, min(2500, total_amount))

        delivery_fee = random.randint(20, 60)

        if random.random() < 0.40:
            discount_applied = 0
        else:
            discount_applied = random.randint(10, 200)

        if status == "Delivered":
            delivery_time_mins = random.randint(15, 90)
            if random.random() < 0.03:
                delivery_time_mins = None
        else:
            delivery_time_mins = None

        orders.append({
            "order_id": f"ORD{i:06d}",
            "customer_id": customer_id,
            "restaurant_id": restaurant_id,
            "rider_id": rider_id,
            "order_date": order_date.strftime("%Y-%m-%d"),
            "order_time": order_time,
            "status": status,
            "payment_method": payment,
            "total_amount": total_amount,
            "delivery_fee": delivery_fee,
            "discount_applied": discount_applied,
            "delivery_time_mins": delivery_time_mins,
        })

        if i % 20000 == 0:
            logger.info(f"  Generated {i}/{n} orders...")
            print(f"    ... {i}/{n} orders generated")

    df = pd.DataFrame(orders)

    n_dupes = int(len(df) * 0.02)
    dupes = df.sample(n=n_dupes, random_state=42)
    df = pd.concat([df, dupes], ignore_index=True)
    df = df.sample(frac=1, random_state=42).reset_index(drop=True)

    df.to_csv("data/raw/orders.csv", index=False)
    logger.info(f"orders.csv saved — {len(df)} rows (including {n_dupes} duplicates)")
    print(f"orders.csv saved — {len(df)} rows (incl. {n_dupes} duplicates)")
    return df


# GENERATE REVIEWS
def generate_reviews(orders_df):
    logger.info("Generating review records (one per Delivered order)...")
    delivered = orders_df[orders_df["status"] == "Delivered"].copy()
    delivered = delivered.drop_duplicates(subset=["order_id"])

    reviews = []
    for idx, (_, row) in enumerate(delivered.iterrows(), start=1):
        food_rating = int(np.clip(np.random.normal(loc=4.0, scale=0.8), 1, 5))
        delivery_rating = random.randint(1, 5)

        reviews.append({
            "review_id": f"REV{idx:06d}",
            "order_id": row["order_id"],
            "customer_id": row["customer_id"],
            "restaurant_id": row["restaurant_id"],
            "food_rating": food_rating,
            "delivery_rating": delivery_rating,
            "review_text": fake.sentence(nb_words=random.randint(6, 15)),
        })

    df = pd.DataFrame(reviews)
    df.to_csv("data/raw/reviews.csv", index=False)
    logger.info(f"reviews.csv saved — {len(df)} rows")
    print(f"reviews.csv saved — {len(df)} rows")
    return df


if __name__ == "__main__":
    os.chdir(os.path.dirname(os.path.abspath(__file__)))

    print("\nGenerating synthetic food delivery data...\n")

    restaurants = generate_restaurants(300)
    customers = generate_customers(1000)
    riders = generate_riders(200)
    orders = generate_orders(restaurants, customers, riders, 80000)
    reviews = generate_reviews(orders)

    print(f"\nData generation complete!")
    print(f"   Restaurants: {len(restaurants):,}")
    print(f"   Customers: {len(customers):,}")
    print(f"   Riders: {len(riders):,}")
    print(f"   Orders: {len(orders):,}")
    print(f"   Reviews: {len(reviews):,}")
