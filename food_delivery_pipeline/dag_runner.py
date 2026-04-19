"""
dag_runner.py
Airflow-like DAG orchestrator for the Food Delivery Pipeline.

Features:
  - TaskStatus enum with PENDING/RUNNING/SUCCESS/FAILED/SKIPPED/RETRYING
  - PipelineTask class with configurable retries and retry delay
  - PipelineDAG class with topological sort and dependency resolution
  - 5-task DAG: generate_data -> run_etl -> (run_analytics, run_streaming) -> finalize
"""

import os
import json
import time
import logging
from datetime import datetime
from enum import Enum
from typing import Callable, Optional, List

os.makedirs("logs", exist_ok=True)

logging.basicConfig(
    filename="logs/pipeline.log",
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)


class TaskStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"
    RETRYING = "retrying"


class PipelineTask:
    """Represents a single task in the DAG with retry logic."""

    def __init__(self, task_id: str, python_callable: Callable,
                 retries: int = 2, retry_delay: float = 1.0,
                 depends_on: Optional[List[str]] = None):
        self.task_id = task_id
        self.callable = python_callable
        self.retries = retries
        self.retry_delay = retry_delay
        self.depends_on = depends_on or []
        self.status = TaskStatus.PENDING
        self.start_time = None
        self.end_time = None
        self.duration_sec = None
        self.error = None
        self.attempt = 0

    def run(self):
        self.status = TaskStatus.RUNNING
        self.start_time = datetime.now()
        self.attempt = 0

        while self.attempt <= self.retries:
            try:
                logger.info(f"Task '{self.task_id}' attempt {self.attempt + 1}/{self.retries + 1}")
                self.callable()
                self.status = TaskStatus.SUCCESS
                self.end_time = datetime.now()
                self.duration_sec = (self.end_time - self.start_time).total_seconds()
                logger.info(f"Task '{self.task_id}' SUCCESS in {self.duration_sec:.1f}s")
                return True

            except Exception as e:
                self.attempt += 1
                self.error = str(e)
                logger.warning(f"Task '{self.task_id}' failed (attempt {self.attempt}): {e}")

                if self.attempt <= self.retries:
                    self.status = TaskStatus.RETRYING
                    logger.info(f"Retrying '{self.task_id}' in {self.retry_delay}s...")
                    time.sleep(self.retry_delay)
                else:
                    self.status = TaskStatus.FAILED
                    self.end_time = datetime.now()
                    self.duration_sec = (self.end_time - self.start_time).total_seconds()
                    logger.error(f"Task '{self.task_id}' FAILED after {self.retries + 1} attempts")
                    return False


class PipelineDAG:
    """Directed Acyclic Graph for pipeline orchestration (Airflow-inspired)."""

    def __init__(self, dag_id: str, schedule: str = "@daily",
                 description: str = ""):
        self.dag_id = dag_id
        self.schedule = schedule
        self.description = description
        self.tasks = {}
        self.created_at = datetime.now()

    def add_task(self, task: PipelineTask):
        self.tasks[task.task_id] = task
        return task

    def _topological_sort(self) -> List[str]:
        """Topological sort via DFS for DAG execution order."""
        visited, order = set(), []

        def dfs(tid):
            if tid in visited:
                return
            visited.add(tid)
            for dep in self.tasks[tid].depends_on:
                if dep in self.tasks:
                    dfs(dep)
            order.append(tid)

        for tid in self.tasks:
            dfs(tid)
        return order

    def run(self):
        """Execute the DAG respecting dependencies."""
        logger.info(f"DAG '{self.dag_id}' started (schedule: {self.schedule})")
        execution_start = datetime.now()
        order = self._topological_sort()

        run_log = {
            "dag_id": self.dag_id,
            "run_id": f"run_{execution_start.strftime('%Y%m%d_%H%M%S')}",
            "started_at": execution_start.isoformat(),
            "schedule": self.schedule,
            "tasks": {},
        }

        print(f"\n  {'-' * 55}")
        print(f"  DAG: {self.dag_id}  |  Schedule: {self.schedule}")
        print(f"  {'-' * 55}")

        for task_id in order:
            task = self.tasks[task_id]

            deps_ok = all(
                self.tasks[dep].status == TaskStatus.SUCCESS
                for dep in task.depends_on
                if dep in self.tasks
            )
            if not deps_ok:
                task.status = TaskStatus.SKIPPED
                print(f"  SKIP [{task_id}] SKIPPED (dependency failed)")
                continue

            print(f"  >  [{task_id}] Running...", end="", flush=True)
            success = task.run()
            icon = "OK" if success else "FAIL"
            dur = f"{task.duration_sec:.1f}s" if task.duration_sec else "?"
            print(f"\r  {icon} [{task_id}] {task.status.value.upper()}  ({dur})")

            run_log["tasks"][task_id] = {
                "status": task.status.value,
                "duration_sec": task.duration_sec,
                "attempts": task.attempt + 1,
                "error": task.error,
            }

        total_sec = (datetime.now() - execution_start).total_seconds()
        success_count = sum(1 for t in self.tasks.values() if t.status == TaskStatus.SUCCESS)
        failed_count = sum(1 for t in self.tasks.values() if t.status == TaskStatus.FAILED)
        skipped_count = sum(1 for t in self.tasks.values() if t.status == TaskStatus.SKIPPED)

        run_log["finished_at"] = datetime.now().isoformat()
        run_log["total_sec"] = round(total_sec, 2)
        run_log["success_count"] = success_count
        run_log["failed_count"] = failed_count

        print(f"  {'-' * 55}")
        print(f"  {success_count} succeeded  {failed_count} failed  {skipped_count} skipped")
        print(f"  Total time: {total_sec:.1f}s")

        log_file = f"logs/dag_run_{run_log['run_id']}.json"
        with open(log_file, "w") as f:
            json.dump(run_log, f, indent=2)
        print(f"  Run log -> {log_file}")

        return run_log


# TASK CALLABLES
def _run_script(path):
    abs_path = os.path.abspath(path)
    with open(abs_path) as f:
        code = f.read()
    exec(compile(code, abs_path, "exec"), {"__name__": "__main__", "__file__": abs_path})


def generate_data():
    _run_script("01_generate_data.py")


def run_etl():
    _run_script("02_etl_pipeline.py")


def run_analytics():
    _run_script("03_analytics.py")


def run_streaming():
    _run_script("04_streaming.py")


def finalize():
    """Print a summary table of all output files with sizes and row counts."""
    import pandas as pd
    print("\n  FINAL OUTPUT SUMMARY")
    print(f"  {'-' * 55}")
    print(f"  {'File':<45} {'Size':>8} {'Rows':>8}")
    print(f"  {'-' * 55}")

    output_files = [
        "data/raw/restaurants.csv",
        "data/raw/customers.csv",
        "data/raw/riders.csv",
        "data/raw/orders.csv",
        "data/raw/reviews.csv",
        "data/processed/master_orders.csv",
        "data/processed/daily_revenue.csv",
        "data/warehouse/food_delivery.db",
        "data/warehouse/rfm_segments.csv",
        "data/warehouse/restaurant_performance.csv",
        "data/warehouse/weekend_analysis.csv",
        "data/warehouse/monthly_revenue.csv",
        "reports/analytics_dashboard.png",
        "reports/data_quality_report.txt",
        "reports/streaming_report.json",
    ]

    for f in output_files:
        if os.path.exists(f):
            size_kb = os.path.getsize(f) / 1024
            rows = ""
            if f.endswith(".csv"):
                try:
                    rows = f"{len(pd.read_csv(f)):,}"
                except Exception:
                    rows = "?"
            elif f.endswith(".db"):
                rows = "DB"
            elif f.endswith(".png"):
                rows = "IMG"
            elif f.endswith(".json"):
                rows = "JSON"
            elif f.endswith(".txt"):
                rows = "TXT"
            print(f"  OK {f:<45} {size_kb:>6.1f}KB {rows:>8}")
        else:
            print(f"  MISS {f:<45} MISSING")

    print(f"  {'-' * 55}")


if __name__ == "__main__":
    os.chdir(os.path.dirname(os.path.abspath(__file__)))

    print("\n" + "=" * 55)
    print("  FOOD DELIVERY END-TO-END PIPELINE ORCHESTRATOR")
    print("  (Simulated Apache Airflow DAG)")
    print("=" * 55)

    dag = PipelineDAG("food_delivery_pipeline")
    dag.add_task(PipelineTask("generate_data", generate_data, retries=2))
    dag.add_task(PipelineTask("run_etl", run_etl, retries=3,
                 depends_on=["generate_data"]))
    dag.add_task(PipelineTask("run_analytics", run_analytics, retries=2,
                 depends_on=["run_etl"]))
    dag.add_task(PipelineTask("run_streaming", run_streaming, retries=1,
                 depends_on=["run_etl"]))
    dag.add_task(PipelineTask("finalize", finalize, retries=1,
                 depends_on=["run_analytics", "run_streaming"]))
    dag.run()

    print("\n" + "=" * 55)
    final_status = "PIPELINE COMPLETE" if all(
        t.status == TaskStatus.SUCCESS for t in dag.tasks.values()
    ) else "PIPELINE FINISHED WITH ERRORS"
    print(f"  {final_status}")
    print("=" * 55)
