from datetime import timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG


with DAG(
    dag_id="olist_analytics_refresh",
    description="Process Olist CDC events and refresh the analytics warehouse",
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["olist", "analytics"],
) as dag:
    refresh_spark = BashOperator(
        task_id="refresh_spark",
        bash_command="""
        set -e
        CDC_TOPIC_PREFIX=$(/opt/spark-venv/bin/python /opt/olist/warehouse_checks.py connector)
        export CDC_TOPIC_PREFIX
        exec /opt/spark-venv/bin/spark-submit --master 'local[2]' --driver-memory 1g \
          --conf spark.jars.ivy=/stream/ivy \
          --conf spark.jars.ivySettings=/opt/olist/streaming/ivy.xml \
          --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8 /opt/olist/streaming/stream.py
        """,
        execution_timeout=timedelta(minutes=30),
        do_xcom_push=False,
    )
    build_dbt = BashOperator(
        task_id="build_dbt",
        bash_command="exec /opt/dbt-venv/bin/dbt build --project-dir /opt/olist/dbt --profiles-dir /opt/olist/dbt",
        execution_timeout=timedelta(minutes=15),
        do_xcom_push=False,
    )
    validate_warehouse = BashOperator(
        task_id="validate_warehouse",
        bash_command="exec /opt/spark-venv/bin/python /opt/olist/warehouse_checks.py warehouse",
        execution_timeout=timedelta(minutes=2),
        do_xcom_push=False,
    )

    refresh_spark >> build_dbt >> validate_warehouse
