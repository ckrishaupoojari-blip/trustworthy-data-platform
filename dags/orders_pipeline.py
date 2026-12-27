import os, sys
os.environ.setdefault("LAKE", "/opt/airflow/lakehouse")
sys.path.insert(0, os.environ.get("SRC_DIR","/opt/airflow/src"))

from datetime import datetime

from airflow import DAG
from openlineage.client.event_v2 import Dataset
from airflow.operators.python import PythonOperator

import pipeline as p

BRONZE = Dataset(namespace="lakehouse", name="bronze/orders")
SILVER_STG = Dataset(namespace="lakehouse", name="staging/silver_orders")
SILVER = Dataset(namespace="lakehouse", name="silver/orders")
GOLD_STG = Dataset(namespace="lakehouse", name="staging/gold_daily_city_sales")
GOLD = Dataset(namespace="lakehouse", name="gold/daily_city_sales")
CHECKS = Dataset(namespace="lakehouse", name="quality/check_results")

with DAG("orders_pipeline", start_date=datetime(2026, 1, 1), schedule=None, catchup=False,
         default_args={"retries": 0}, tags=["trust-platform"]):

    silver_build = PythonOperator(task_id="silver_build", python_callable=p.silver_build,
                                  inlets=[BRONZE], outlets=[SILVER_STG])
    silver_audit = PythonOperator(task_id="silver_audit", python_callable=p.silver_audit,
                                  inlets=[SILVER_STG], outlets=[CHECKS])
    silver_publish = PythonOperator(task_id="silver_publish", python_callable=p.silver_publish,
                                    inlets=[SILVER_STG], outlets=[SILVER])
    gold_build = PythonOperator(task_id="gold_build", python_callable=p.gold_build,
                                inlets=[SILVER], outlets=[GOLD_STG])
    gold_audit = PythonOperator(task_id="gold_audit", python_callable=p.gold_audit,
                                inlets=[GOLD_STG], outlets=[CHECKS])
    gold_publish = PythonOperator(task_id="gold_publish", python_callable=p.gold_publish,
                                  inlets=[GOLD_STG], outlets=[GOLD])

    silver_build >> silver_audit >> silver_publish >> gold_build >> gold_audit >> gold_publish
