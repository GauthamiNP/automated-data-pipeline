FROM apache/airflow:3.4.1-python3.13

# dbt gets its own environment so its dependencies cannot clash with Airflow's.
RUN python -m venv /home/airflow/dbt \
    && /home/airflow/dbt/bin/pip install --no-cache-dir dbt-core==1.12.8 dbt-postgres==1.11.0

# Volumes take their ownership from these folders.
USER root
RUN install -d -o airflow -g root /exports
USER airflow

ENV PIPELINE_HOME=/opt/pipeline \
    PYTHONPATH=/opt/pipeline/src \
    DBT_BIN=/home/airflow/dbt/bin/dbt \
    DBT_TARGET_PATH=/tmp/dbt/target \
    DBT_LOG_PATH=/tmp/dbt/logs \
    EXPORT_PATH=/exports/latest.json

COPY src /opt/pipeline/src
COPY dbt /opt/pipeline/dbt
COPY airflow/dags /opt/airflow/dags
