from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG("hello_lineage", start_date=datetime(2026, 1, 1), schedule=None, catchup=False):
    a = BashOperator(task_id="say_hi", bash_command="echo hi")
    b = BashOperator(task_id="say_bye", bash_command="echo bye")
    a >> b
