"""Airflow DAG: dim load -> bronze consume -> silver -> dbt (manual trigger for local MVP)."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "de-clickstream",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="clickstream_pipeline",
    default_args=default_args,
    description="Clickstream dim, bronze, silver, dbt",
    schedule_interval="@hourly",
    start_date=datetime(2026, 6, 1),
    catchup=False,
    tags=["clickstream"],
) as dag:
    load_dim = BashOperator(
        task_id="load_dim_campaigns",
        bash_command="python3 /opt/airflow/scripts/load_dim_campaigns.py --csv /opt/airflow/samples/campaigns.csv",
    )

    bronze = BashOperator(
        task_id="bronze_consume_kafka",
        bash_command="python3 /opt/airflow/scripts/bronze_consume_kafka.py --max-messages 1000",
    )

    silver = BashOperator(
        task_id="silver_sessions",
        bash_command="python3 /opt/airflow/scripts/silver_sessions.py",
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command="cd /opt/airflow/dbt && dbt build --profiles-dir /opt/airflow/dbt",
    )

    load_dim >> bronze >> silver >> dbt_build
