FROM apache/airflow:3.1.8-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/* \
    && install -d -o airflow -g 0 /opt/airflow/state /opt/olist/dbt /opt/spark-venv /opt/dbt-venv

USER airflow
RUN python -m venv /opt/spark-venv \
    && /opt/spark-venv/bin/pip install --no-cache-dir 'pyspark==3.5.8' 'psycopg[binary]==3.2.9' \
    && python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/pip install --no-cache-dir 'dbt-core==1.10.15' 'dbt-postgres==1.10.2'

COPY --chown=airflow:0 airflow/dags/ /opt/airflow/dags/
COPY --chown=airflow:0 airflow/warehouse_checks.py /opt/olist/
COPY --chown=airflow:0 streaming/stream.py streaming/ivy.xml /opt/olist/streaming/
COPY --chown=airflow:0 analytics/dbt/ /opt/olist/dbt/
