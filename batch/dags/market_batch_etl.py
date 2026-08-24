from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'market_batch_etl',
    default_args=default_args,
    description='Batch ETL to transform raw market ticks into data warehouse using dbt',
    schedule_interval=timedelta(days=1),
    start_date=datetime(2026, 8, 23),
    catchup=False,
    tags=['market', 'batch', 'dbt'],
) as dag:

    dbt_build = BashOperator(
        task_id='dbt_build',
        bash_command='cd /opt/airflow/dbt_market && dbt build --profiles-dir .',
    )

    dbt_build
