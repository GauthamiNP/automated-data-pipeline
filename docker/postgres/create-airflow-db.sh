#!/bin/sh
# Airflow keeps its own state in a separate database on the same server.
set -eu
psql -v ON_ERROR_STOP=1 -v password="$AIRFLOW_DB_PASSWORD" --username "$POSTGRES_USER" <<'SQL'
create role airflow login password :'password';
create database airflow owner airflow;
SQL
