FROM python:3.11-slim-bookworm
WORKDIR /project
ENV DBT_PROFILES_DIR=/project
RUN pip install --no-cache-dir 'dbt-core==1.10.15' 'dbt-postgres==1.10.2'
COPY . .
ENTRYPOINT ["dbt"]
