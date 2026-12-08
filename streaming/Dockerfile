FROM python:3.11-slim-bookworm
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless ca-certificates \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir 'pyspark==3.5.8' 'psycopg[binary]==3.2.9'
WORKDIR /app
COPY ivy.xml stream.py ./
ENTRYPOINT ["spark-submit", "--master", "local[2]", "--driver-memory", "1g", "--conf", "spark.jars.ivy=/stream/ivy", "--conf", "spark.jars.ivySettings=/app/ivy.xml", "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8", "/app/stream.py"]
