import os, sys
os.environ.setdefault("LAKE", "/opt/airflow/lakehouse")
sys.path.insert(0, os.environ.get("SRC_DIR", "/opt/airflow/src"))

from datetime import datetime

from airflow import DAG
from openlineage.client.event_v2 import Dataset
from airflow.operators.python import PythonOperator

import extras

GOLD = Dataset(namespace="lakehouse", name="gold/daily_city_sales")
REPORT = Dataset(namespace="lakehouse", name="gold/executive_report")

# Reads Gold, so it is DOWNSTREAM of the orders pipeline.
with DAG("revenue_report", start_date=datetime(2026, 1, 1), schedule="*/2 * * * *", catchup=False,
         is_paused_upon_creation=False, max_active_runs=1, default_args={"retries": 0},
         tags=["trust-platform"]):
    PythonOperator(task_id="build_exec_report", python_callable=extras.build_exec_report,
                   inlets=[GOLD], outlets=[REPORT])
