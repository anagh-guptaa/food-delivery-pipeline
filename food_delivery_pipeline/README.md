# 🍔 Food Delivery Analytics Data Pipeline

> End-to-End Data Engineering Project — Zomato/Swiggy-style analytics pipeline built with Python.

## 🏗 Architecture

```
RAW DATA (CSV)
     │
     ▼
┌──────────────────┐    ┌──────────────────┐    ┌───────────────────┐
│ 01_generate_data │───▶│ 02_etl_pipeline  │───▶│  03_analytics     │
│ Faker + NumPy    │    │ Extract          │    │  SQL + Pandas     │
│ 5 CSVs, 80K ord  │    │ Transform        │    │  8-Panel Dashboard│
│ City-consistent  │    │ Load → SQLite    │    │  RFM + KPIs       │
└──────────────────┘    └──────────────────┘    └───────────────────┘
                               │                         │
                               ▼                         ▼
                    ┌──────────────────┐    ┌──────────────────────┐
                    │ 04_streaming.py  │    │  SQLite Warehouse    │
                    │ Kafka (sim)      │    │  Star Schema         │
                    │ Order State FSM  │    │  dim_customers       │
                    │ Micro-batch      │    │  dim_restaurants     │
                    └──────────────────┘    │  dim_riders          │
                               │           │  fact_orders          │
                               ▼           │  fact_reviews         │
                    ┌──────────────────┐    └──────────────────────┘
                    │ dag_runner.py    │
                    │ Airflow-like DAG │
                    │ Retries + Deps   │
                    └──────────────────┘
```

## 📦 Tech Stack

| Layer | Technology |
|-------|-----------|
| Language | Python 3.10+ |
| Data Manipulation | Pandas, NumPy |
| Database | SQLite (data warehouse) |
| Visualization | Matplotlib, Seaborn |
| Data Generation | Faker (en_IN locale) |
| Orchestration | Custom DAG (Airflow-inspired) |
| Streaming | Kafka simulation (pure Python) |
| Logging | Python logging module |

## 🚀 Quick Start

```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. Run the full pipeline (single command)
python main.py

# 3. Or run individual stages
python 01_generate_data.py
python 02_etl_pipeline.py
python 03_analytics.py
python 04_streaming.py

# 4. Run with DAG orchestrator (with retries & dependency resolution)
python dag_runner.py
```

## 📁 Project Structure

```
food_delivery_pipeline/
├── main.py                          # Master runner — single entry point
├── requirements.txt                 # pip dependencies
├── README.md                        # This file
├── 01_generate_data.py              # Data generation (Faker + NumPy)
├── 02_etl_pipeline.py               # ETL: Extract → Transform → Load
├── 03_analytics.py                  # 8-panel dashboard + RFM + analytics
├── 04_streaming.py                  # Kafka sim + order state machine
├── dag_runner.py                    # Airflow-like DAG orchestrator
├── data/
│   ├── raw/                         # Generated CSVs (5 files)
│   ├── processed/                   # Cleaned & merged data
│   └── warehouse/                   # SQLite DB + analytical CSVs
├── reports/
│   ├── analytics_dashboard.png      # 8-panel dark-theme dashboard
│   ├── data_quality_report.txt      # Null/duplicate/outlier report
│   └── streaming_report.json        # Kafka + streaming stats
└── logs/
    └── pipeline.log                 # Full execution log
```

## 📊 Dashboard Panels

The analytics engine generates an 8-panel dark-theme dashboard:

| # | Panel | Chart Type |
|---|-------|-----------|
| 1 | Hourly Order Volume | Bar chart with lunch/dinner peak markers |
| 2 | City-wise Revenue | Horizontal bar (₹ values) |
| 3 | Cuisine Popularity | Pie chart (top 6) |
| 4 | Daily Revenue Trend | Line + 7-day rolling average |
| 5 | Payment Method Split | Donut chart |
| 6 | Top 10 Restaurants | Horizontal bar by revenue |
| 7 | Delivery Time by City | Box plot |
| 8 | Cancellation Rate | Bar chart by city |

## 🔍 Key Features

- **City-Consistent Data**: All entities (restaurants, customers, riders) share the same 7 Indian cities; orders only pair entities from matching cities
- **Star Schema Warehouse**: `dim_customers`, `dim_restaurants`, `dim_riders`, `fact_orders`, `fact_reviews` with SQL indexes
- **RFM Customer Segmentation**: Champions, Loyal, At Risk, Lost — computed via pd.qcut scoring
- **Data Quality Engine**: Null counts, duplicate detection, IQR outlier flagging
- **Kafka Simulation**: 3-partition topic with consistent hash routing, consumer group offsets
- **Order State Machine**: ORDER_PLACED → RESTAURANT_ACCEPTED → RIDER_ASSIGNED → PICKED_UP → DELIVERED
- **Airflow-like DAG**: Topological sort, dependency resolution, configurable retries, JSON audit logs
- **Micro-batch Streaming**: Process orders.csv in 1000-row batches with running revenue

## 📈 Sample KPIs Generated

- **1,000 customers** · **300 restaurants** · **200 riders** · **80,000+ orders**
- 8-panel analytics dashboard (dark theme, 150 DPI)
- Revenue breakdown by city, cuisine, payment method
- Daily + monthly revenue trends
- Customer RFM segments (Champions, Loyal, At Risk, Lost)
- Restaurant performance rankings
- City-level cancellation rates and delivery time distributions
- Kafka streaming: 500 events across 3 partitions with state tracking
