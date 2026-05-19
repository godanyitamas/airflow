import sys
sys.path.append('/opt/airflow')

from airflow import DAG
from airflow.operators.python import PythonOperator
from include.etl.openweather_etl_functions import extract, transform, load
from datetime import datetime

with DAG(
    dag_id="weather_etl",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",          # runs once a day
    catchup=False
) as dag:

    extract_task = PythonOperator(
        task_id="extract",
        python_callable=extract
    )

    transform_task = PythonOperator(
        task_id="transform",
        python_callable=transform
    )

    load_task = PythonOperator(
        task_id="load",
        python_callable=load
    )

    # This defines the order: extract → transform → load
    extract_task >> transform_task >> load_task