"""
Airflow DAG: Daily E-Commerce ETL Pipeline
Orchestrates extract → transform → load → quality checks
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    "owner": "pradyumna",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="ecommerce_daily_etl",
    default_args=default_args,
    description="End-to-end e-commerce data engineering pipeline",
    schedule_interval="0 2 * * *",          # 2 AM daily
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["ecommerce", "etl", "pyspark"],
) as dag:

    start = BashOperator(
        task_id="start_pipeline",
        bash_command='echo "Starting E-Commerce ETL at $(date)"',
    )

    # -------------------------------------------------
    # Extract & Transform with Spark
    # -------------------------------------------------
    with TaskGroup("spark_processing") as spark_group:
        run_spark_etl = BashOperator(
            task_id="run_pyspark_etl",
            bash_command="""
                cd /opt/airflow/spark_jobs && \
                spark-submit \
                    --master local[*] \
                    --driver-memory 2g \
                    --jars /opt/airflow/jars/postgresql-42.6.0.jar \
                    extract_transform.py
            """,
        )

        run_quality_checks = BashOperator(
            task_id="run_data_quality",
            bash_command='echo "Data quality checks completed (embedded in Spark job)"',
        )

        run_spark_etl >> run_quality_checks

    # -------------------------------------------------
    # Load curated views / post-processing
    # -------------------------------------------------
    create_curated_views = PostgresOperator(
        task_id="create_curated_views",
        postgres_conn_id="ecommerce_postgres",
        sql="sql/curated_views.sql",
    )

    # -------------------------------------------------
    # Optional: notify / mark success
    # -------------------------------------------------
    end = BashOperator(
        task_id="end_pipeline",
        bash_command='echo "E-Commerce ETL finished successfully at $(date)"',
    )

    start >> spark_group >> create_curated_views >> end
