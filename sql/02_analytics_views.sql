\connect customer360_dw;

-- =============================================================================
-- Operational Observability Tables (Pipeline Audit & Data Quality Metrics)
-- Note: Analytical views and risk scoring logic are owned solely by dbt
--       (Single Source of Truth) to prevent DDL/dbt dependency conflicts.
-- =============================================================================

CREATE TABLE IF NOT EXISTS analytics.pipeline_runs (
    run_id SERIAL PRIMARY KEY,
    run_date DATE NOT NULL,
    batch_id VARCHAR(64) NOT NULL,
    pipeline_name VARCHAR(100) NOT NULL,
    status VARCHAR(20) NOT NULL,
    records_processed INTEGER,
    quarantined_records INTEGER DEFAULT 0,
    run_duration DECIMAL(10, 2),
    error_message TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (run_date, pipeline_name)
);

CREATE TABLE IF NOT EXISTS analytics.data_quality_metrics (
    metric_id SERIAL PRIMARY KEY,
    batch_id VARCHAR(64) NOT NULL,
    table_name VARCHAR(100) NOT NULL,
    metric_name VARCHAR(100) NOT NULL,
    metric_value DECIMAL(15, 4),
    threshold_value DECIMAL(15, 4),
    status VARCHAR(20) NOT NULL,
    check_date DATE DEFAULT CURRENT_DATE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (batch_id, table_name, metric_name)
);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_date ON analytics.pipeline_runs(run_date DESC);
CREATE INDEX IF NOT EXISTS idx_dq_metrics_batch ON analytics.data_quality_metrics(batch_id, table_name);

-- Grant permissions to dbt_runner (for Airflow audit) and bi_readonly (for dashboards)
GRANT SELECT, INSERT, UPDATE ON analytics.pipeline_runs, analytics.data_quality_metrics TO dbt_runner;
GRANT USAGE, SELECT ON SEQUENCE analytics.pipeline_runs_run_id_seq, analytics.data_quality_metrics_metric_id_seq TO dbt_runner;
GRANT SELECT ON analytics.pipeline_runs, analytics.data_quality_metrics TO bi_readonly;
