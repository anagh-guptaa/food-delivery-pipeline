#!/usr/bin/env python3
"""
main.py
Single entry point for the Food Delivery Analytics Pipeline.
Run: python main.py

Stages:
  [1] Data Generation - 5 CSVs (restaurants, customers, riders, orders, reviews)
  [2] ETL Pipeline    - Extract -> Transform -> Load into SQLite star schema
  [3] Analytics Engine- 8-panel dashboard + RFM + analytical CSVs
  [4] Streaming Engine- Kafka simulation + micro-batch streaming
"""

import os
import sys
import time
import logging
from datetime import datetime

ROOT = os.path.dirname(os.path.abspath(__file__))
os.chdir(ROOT)
sys.path.insert(0, ROOT)

for d in ["data/raw", "data/processed", "data/warehouse", "logs", "reports"]:
    os.makedirs(d, exist_ok=True)

logging.basicConfig(
    filename="logs/pipeline.log",
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

BANNER = """
==============================================================
     FOOD DELIVERY ANALYTICS DATA PIPELINE
     End-to-End Data Engineering Project

  Stages:
   [1] Data Generation  - 300 restaurants, 1K customers
                          200 riders, 80K orders, reviews
   [2] ETL Pipeline     - Clean -> Transform -> SQLite Star
   [3] Analytics Engine - 8-Panel Dashboard + RFM + KPIs
   [4] Streaming Engine - Kafka Sim + Order State Machine
==============================================================
"""


def run_stage(stage_name: str, script_path: str) -> bool:
    """Execute a pipeline stage by exec()ing its script."""
    print(f"\n{'=' * 60}")
    print(f"  STAGE: {stage_name}")
    print(f"{'=' * 60}")
    start = time.time()
    try:
        abs_path = os.path.abspath(script_path)
        with open(abs_path) as f:
            code = f.read()
        exec(compile(code, abs_path, "exec"),
             {"__name__": "__main__", "__file__": abs_path})
        elapsed = time.time() - start
        print(f"\n  {stage_name} complete in {elapsed:.1f}s")
        return True
    except Exception as e:
        elapsed = time.time() - start
        print(f"\n  {stage_name} FAILED after {elapsed:.1f}s: {e}")
        logging.error(f"Stage '{stage_name}' failed: {e}")
        import traceback
        traceback.print_exc()
        return False


def print_summary():
    """Print a table of all output files with sizes and row counts."""
    print("\n" + "=" * 60)
    print("  PIPELINE OUTPUT SUMMARY")
    print("=" * 60)

    outputs = {
        "Raw Data": [
            "data/raw/restaurants.csv",
            "data/raw/customers.csv",
            "data/raw/riders.csv",
            "data/raw/orders.csv",
            "data/raw/reviews.csv",
        ],
        "Processed Data": [
            "data/processed/master_orders.csv",
            "data/processed/daily_revenue.csv",
        ],
        "Data Warehouse": [
            "data/warehouse/food_delivery.db",
            "data/warehouse/rfm_segments.csv",
            "data/warehouse/restaurant_performance.csv",
            "data/warehouse/weekend_analysis.csv",
            "data/warehouse/monthly_revenue.csv",
        ],
        "Reports": [
            "reports/analytics_dashboard.png",
            "reports/data_quality_report.txt",
            "reports/streaming_report.json",
        ],
    }

    total_size = 0
    for section, files in outputs.items():
        print(f"\n  [{section}]")
        for f in files:
            if os.path.exists(f):
                size_kb = os.path.getsize(f) / 1024
                total_size += size_kb
                extra = ""
                if f.endswith(".csv"):
                    try:
                        import pandas as pd
                        rows = len(pd.read_csv(f))
                        extra = f"  ({rows:,} rows)"
                    except Exception:
                        pass
                print(f"    OK {f:<50} {size_kb:6.1f} KB{extra}")
            else:
                print(f"    MISS {f}  (missing)")

    print(f"\n  Total output size: {total_size / 1024:.2f} MB")
    print("=" * 60)


if __name__ == "__main__":
    pipeline_start = datetime.now()
    print(BANNER)
    print(f"  Started: {pipeline_start.strftime('%Y-%m-%d %H:%M:%S')}")

    stages = [
        ("Data Generation", "01_generate_data.py"),
        ("ETL Pipeline", "02_etl_pipeline.py"),
        ("Analytics Engine", "03_analytics.py"),
        ("Streaming Engine", "04_streaming.py"),
    ]

    results = []
    for stage_name, script in stages:
        ok = run_stage(stage_name, script)
        results.append((stage_name, ok))

    print_summary()

    elapsed_total = (datetime.now() - pipeline_start).total_seconds()
    passed = sum(1 for _, ok in results if ok)
    failed = sum(1 for _, ok in results if not ok)

    print(f"\n  Pipeline finished in {elapsed_total:.1f}s")
    print(f"  Stages: {passed} passed  |  {failed} failed")

    if failed == 0:
        print("\n  ALL STAGES PASSED - Pipeline is production-ready!")
    else:
        print("\n  Some stages failed. Check logs/pipeline.log for details.")
