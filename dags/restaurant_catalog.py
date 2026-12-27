import os, sys
os.environ.setdefault("LAKE", "/opt/airflow/lakehouse")
sys.path.insert(0, os.environ.get("SRC_DIR", "/opt/airflow/src"))

from datetime import datetime

from airflow import DAG
from openlineage.client.event_v2 import Dataset
from airflow.operators.python import PythonOperator

import extras

SEED = Dataset(namespace="synthetic", name="restaurants_seed")
RESTAURANTS = Dataset(namespace="lakehouse", name="silver/restaurants")

# Has nothing to do with orders, so it must keep running during an orders incident.
with DAG("restaurant_catalog", start_date=datetime(2026, 1, 1), schedule="*/3 * * * *", catchup=False,
         is_paused_upon_creation=False, max_active_runs=1, default_args={"retries": 0},
         tags=["trust-platform"]):
    PythonOperator(task_id="refresh_restaurants", python_callable=extras.refresh_restaurants,
                   inlets=[SEED], outlets=[RESTAURANTS])
