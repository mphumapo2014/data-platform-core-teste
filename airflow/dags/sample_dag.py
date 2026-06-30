"""
Generic Sample DAG.
This is a boilerplate/template DAG for testing the Airflow setup.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

def hello_world():
    print("Hello from the generic Data Platform Core pipeline!")

default_args = {
    "owner": "LAMFO UNB",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    "generic_sample_dag",
    default_args=default_args,
    description="A simple generic sample DAG",
    schedule_interval=None,
    catchup=False,
    tags=["boilerplate", "test"],
) as dag:

    start = EmptyOperator(task_id="start")
    
    hello_task = PythonOperator(
        task_id="hello_task",
        python_callable=hello_world
    )
    
    end = EmptyOperator(task_id="end")

    start >> hello_task >> end
