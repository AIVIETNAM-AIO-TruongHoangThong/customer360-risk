#!/bin/bash
set -euo pipefail

# AWS Well-Architected Framework:
# - Reliability (Fault Isolation): Separate databases for Airflow metadata, Metabase metadata, and DWH.
# - Security (Least Privilege & Zero Hardcoded Secrets): Passwords injected via environment variables.

ETL_WRITER_PASSWORD="${ETL_WRITER_PASSWORD:-change_me_etl_writer}"
DBT_RUNNER_PASSWORD="${DBT_RUNNER_PASSWORD:-change_me_dbt_runner}"
BI_READONLY_PASSWORD="${BI_READONLY_PASSWORD:-change_me_bi_readonly}"

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    -- Create isolated metadata databases if they do not exist
    SELECT 'CREATE DATABASE airflow_meta'
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow_meta')\gexec

    SELECT 'CREATE DATABASE metabase_meta'
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'metabase_meta')\gexec

    -- Create least-privilege RBAC roles
    DO \$\$
    BEGIN
        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'etl_writer') THEN
            CREATE ROLE etl_writer LOGIN PASSWORD '${ETL_WRITER_PASSWORD}';
        END IF;
        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'dbt_runner') THEN
            CREATE ROLE dbt_runner LOGIN PASSWORD '${DBT_RUNNER_PASSWORD}';
        END IF;
        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'bi_readonly') THEN
            CREATE ROLE bi_readonly LOGIN PASSWORD '${BI_READONLY_PASSWORD}';
        END IF;
    END
    \$\$;

    GRANT CONNECT ON DATABASE ${POSTGRES_DB} TO etl_writer, dbt_runner, bi_readonly;
EOSQL
