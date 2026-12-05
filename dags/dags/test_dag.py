from airflow.decorators import dag, task
from datetime import datetime
import logging


@dag(
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["test"]
)
def hello_airflow_dag():

    @task
    def say_hello():
        logging.info("✅ DAG is running successfully!")

    say_hello()


hello_airflow_dag()
