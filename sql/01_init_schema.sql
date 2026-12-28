\connect customer360_dw;

-- =============================================================================
-- Schemas (Layered Architecture + Quarantine DLQ + SCD2 Snapshots)
-- =============================================================================
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS staging_quarantine;
CREATE SCHEMA IF NOT EXISTS dbt_staging;
CREATE SCHEMA IF NOT EXISTS warehouse;
CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS snapshots;

SET search_path TO staging, staging_quarantine, dbt_staging, warehouse, analytics, snapshots, public;

-- =============================================================================
-- Staging Raw Tables (Populated by Spark Ingestion - VARCHAR keys match generator)
-- =============================================================================
CREATE TABLE IF NOT EXISTS staging.customers (
    customer_id VARCHAR(64) NOT NULL,
    name VARCHAR(255),
    date_of_birth DATE,
    address TEXT,
    city VARCHAR(100),
    state VARCHAR(100),
    zip_code VARCHAR(20),
    phone VARCHAR(30),
    email VARCHAR(255),
    annual_income DOUBLE PRECISION,
    job_title VARCHAR(255),
    employment_status VARCHAR(50),
    marital_status VARCHAR(50),
    created_date DATE,
    _batch_id VARCHAR(64) NOT NULL,
    _source_file TEXT,
    _data_source VARCHAR(100),
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS staging.transactions (
    transaction_id VARCHAR(64) NOT NULL,
    customer_id VARCHAR(64) NOT NULL,
    transaction_type VARCHAR(50),
    amount DOUBLE PRECISION,
    timestamp TIMESTAMP,
    merchant_name VARCHAR(255),
    merchant_category VARCHAR(100),
    location_city VARCHAR(100),
    location_state VARCHAR(100),
    is_weekend BOOLEAN,
    hour INTEGER,
    is_online BOOLEAN,
    is_fraud BOOLEAN,
    _batch_id VARCHAR(64) NOT NULL,
    _source_file TEXT,
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS staging.credit_scores (
    customer_id VARCHAR(64) NOT NULL,
    credit_score INTEGER,
    score_date DATE,
    credit_history_length INTEGER,
    number_of_accounts INTEGER,
    total_debt DOUBLE PRECISION,
    credit_utilization DOUBLE PRECISION,
    _batch_id VARCHAR(64) NOT NULL,
    _source_file TEXT,
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- =============================================================================
-- Quarantine / Dead Letter Queue (DLQ) Tables for Dirty Records
-- =============================================================================
CREATE TABLE IF NOT EXISTS staging_quarantine.customers_dlq (
    customer_id VARCHAR(64),
    name VARCHAR(255),
    email VARCHAR(255),
    _corrupt_record TEXT,
    _error_reason VARCHAR(255) NOT NULL,
    _batch_id VARCHAR(64) NOT NULL,
    _source_file TEXT,
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS staging_quarantine.transactions_dlq (
    transaction_id VARCHAR(64),
    customer_id VARCHAR(64),
    amount DOUBLE PRECISION,
    _corrupt_record TEXT,
    _error_reason VARCHAR(255) NOT NULL,
    _batch_id VARCHAR(64) NOT NULL,
    _source_file TEXT,
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS staging_quarantine.credit_scores_dlq (
    customer_id VARCHAR(64),
    credit_score INTEGER,
    _corrupt_record TEXT,
    _error_reason VARCHAR(255) NOT NULL,
    _batch_id VARCHAR(64) NOT NULL,
    _source_file TEXT,
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- =============================================================================
-- Indexes for Staging & Quarantine Query Performance
-- =============================================================================
CREATE INDEX IF NOT EXISTS idx_staging_customers_batch ON staging.customers(_batch_id);
CREATE INDEX IF NOT EXISTS idx_staging_customers_id ON staging.customers(customer_id);
CREATE INDEX IF NOT EXISTS idx_staging_transactions_batch ON staging.transactions(_batch_id);
CREATE INDEX IF NOT EXISTS idx_staging_transactions_cust ON staging.transactions(customer_id);
CREATE INDEX IF NOT EXISTS idx_staging_transactions_ts ON staging.transactions(timestamp);
CREATE INDEX IF NOT EXISTS idx_staging_credit_batch ON staging.credit_scores(_batch_id);
CREATE INDEX IF NOT EXISTS idx_staging_credit_cust ON staging.credit_scores(customer_id);

-- =============================================================================
-- RBAC Least-Privilege Grants
-- =============================================================================
-- 1. etl_writer: write to staging & staging_quarantine only
GRANT USAGE, CREATE ON SCHEMA staging, staging_quarantine TO etl_writer;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA staging, staging_quarantine TO etl_writer;
ALTER DEFAULT PRIVILEGES IN SCHEMA staging GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON TABLES TO etl_writer;
ALTER DEFAULT PRIVILEGES IN SCHEMA staging_quarantine GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON TABLES TO etl_writer;

-- 2. dbt_runner: read staging & quarantine; own/manage warehouse, analytics, snapshots
GRANT USAGE ON SCHEMA staging, staging_quarantine TO dbt_runner;
GRANT SELECT ON ALL TABLES IN SCHEMA staging, staging_quarantine TO dbt_runner;
ALTER DEFAULT PRIVILEGES FOR ROLE etl_writer IN SCHEMA staging GRANT SELECT ON TABLES TO dbt_runner;
ALTER DEFAULT PRIVILEGES FOR ROLE etl_writer IN SCHEMA staging_quarantine GRANT SELECT ON TABLES TO dbt_runner;

GRANT ALL PRIVILEGES ON SCHEMA dbt_staging, warehouse, analytics, snapshots TO dbt_runner;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA dbt_staging, warehouse, analytics, snapshots TO dbt_runner;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA dbt_staging, warehouse, analytics, snapshots TO dbt_runner;
ALTER DEFAULT PRIVILEGES IN SCHEMA dbt_staging GRANT ALL ON TABLES TO dbt_runner;
ALTER DEFAULT PRIVILEGES IN SCHEMA warehouse GRANT ALL ON TABLES TO dbt_runner;
ALTER DEFAULT PRIVILEGES IN SCHEMA analytics GRANT ALL ON TABLES TO dbt_runner;
ALTER DEFAULT PRIVILEGES IN SCHEMA snapshots GRANT ALL ON TABLES TO dbt_runner;

-- 3. bi_readonly: read-only access on analytics schema (PII-masked views & KPIs)
GRANT USAGE ON SCHEMA analytics TO bi_readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA analytics TO bi_readonly;
ALTER DEFAULT PRIVILEGES FOR ROLE dbt_runner IN SCHEMA analytics GRANT SELECT ON TABLES TO bi_readonly;
ALTER DEFAULT PRIVILEGES IN SCHEMA analytics GRANT SELECT ON TABLES TO bi_readonly;
