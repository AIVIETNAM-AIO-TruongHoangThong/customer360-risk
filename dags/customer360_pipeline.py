"""
dags/customer360_pipeline.py
----------------------------
Well-Architected Customer 360 & Risk Scoring ELT DAG:
- Reliability: Idempotent batch_id ({{ ds_nodash }}), exponential backoff retries, dbt build + snapshot.
- Security: Least-privilege Spark & dbt connections injected via environment / Airflow Connections.
- Observability: Automated pipeline_runs and data_quality_metrics audit recording.
"""

from __future__ import annotations

import os
import random
import subprocess
from datetime import UTC, datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.utils.task_group import TaskGroup


def generate_synthetic_data(**context) -> None:
    scripts_dir = os.environ.get("AIRFLOW_SCRIPTS_DIR", "/opt/airflow/scripts")
    data_dir = os.environ.get("AIRFLOW_DATA_DIR", "/opt/airflow/data/raw")
    os.makedirs(data_dir, exist_ok=True)

    customers_file = os.path.join(data_dir, "customers.csv")
    is_first_run = not os.path.exists(customers_file)

    if is_first_run:
        num_customers = random.randint(10000, 15000)
        num_transactions = random.randint(15, 25)
        cmd = [
            "python",
            os.path.join(scripts_dir, "generate_data.py"),
            "--customers",
            str(num_customers),
            "--transactions",
            str(num_transactions),
            "--output",
            data_dir,
        ]
    else:
        num_customers = random.randint(500, 1000)
        num_transactions = random.randint(10, 20)
        cmd = [
            "python",
            os.path.join(scripts_dir, "generate_data.py"),
            "--customers",
            str(num_customers),
            "--transactions",
            str(num_transactions),
            "--output",
            data_dir,
            "--incremental",
        ]

    try:
        subprocess.run(cmd, capture_output=True, text=True, check=True)
    except subprocess.CalledProcessError as exc:
        raise RuntimeError(f"Data generation failed: {exc.stderr}") from exc


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1, tzinfo=UTC),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15),
}

DBT_DIR = os.environ.get("AIRFLOW_DBT_DIR", "/opt/airflow/dbt")
DATA_DIR = os.environ.get("AIRFLOW_DATA_DIR", "/opt/airflow/data/raw")

with DAG(
    dag_id="customer360_risk_pipeline",
    default_args=default_args,
    description="Well-Architected Customer 360 ELT Pipeline (Spark EL + Quarantine + dbt + SCD2)",
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["customer360", "risk-scoring", "elt", "dbt", "well-architected"],
) as dag:
    # 1. Data Generation (Simulating daily batch feed)
    with TaskGroup("data_generation") as data_gen_group:
        generate_data_task = PythonOperator(
            task_id="generate_synthetic_data",
            python_callable=generate_synthetic_data,
        )

    # 2. Extract & Load (PySpark with explicit schema, DLQ quarantine, idempotent batch)
    with TaskGroup("extract_and_load") as el_group:
        spark_ingestion_task = SparkSubmitOperator(
            task_id="spark_data_ingestion",
            application="/opt/airflow/spark_jobs/ingestion_etl.py",
            conn_id="spark_default",
            conf={
                "spark.executor.memory": "1g",
                "spark.driver.memory": "1g",
                "spark.executor.cores": "1",
                "spark.sql.adaptive.enabled": "true",
            },
            packages="org.postgresql:postgresql:42.7.4",
            application_args=[DATA_DIR, "--batch-id", "{{ ds_nodash }}"],
        )

    # 3. Transform, Test & SCD2 Snapshot (dbt Core - Single Source of Truth)
    with TaskGroup("transform_and_test") as transform_group:
        dbt_deps_task = BashOperator(
            task_id="dbt_deps",
            bash_command=f"dbt deps --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}",
        )

        dbt_source_freshness_task = BashOperator(
            task_id="dbt_source_freshness",
            bash_command=(f"dbt source freshness --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}"),
        )

        dbt_build_task = BashOperator(
            task_id="dbt_build",
            bash_command=f"dbt build --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}",
        )

        dbt_snapshot_task = BashOperator(
            task_id="dbt_snapshot",
            bash_command=f"dbt snapshot --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}",
        )

        dbt_deps_task >> dbt_source_freshness_task >> dbt_build_task >> dbt_snapshot_task

    # 4. Operational Observability: Pipeline Runs & Data Quality Metrics Audit
    with TaskGroup("observability_audit") as audit_group:
        update_lineage_task = SQLExecuteQueryOperator(
            task_id="update_pipeline_audit",
            conn_id="postgres_default",
            sql="""
                INSERT INTO analytics.pipeline_runs (
                    run_date,
                    batch_id,
                    pipeline_name,
                    status,
                    records_processed,
                    quarantined_records,
                    run_duration,
                    created_at
                )
                VALUES (
                    '{{ ds }}'::date,
                    '{{ ds_nodash }}',
                    'customer360_risk_pipeline',
                    'SUCCESS',
                    (SELECT COUNT(*) FROM analytics.customer_360),
                    (
                        (SELECT COUNT(*) FROM staging_quarantine.customers_dlq WHERE _batch_id = '{{ ds_nodash }}')
                        + (SELECT COUNT(*) FROM staging_quarantine.transactions_dlq WHERE _batch_id = '{{ ds_nodash }}')
                        + (SELECT COUNT(*) FROM staging_quarantine.credit_scores_dlq WHERE _batch_id = '{{ ds_nodash }}')
                    ),
                    GREATEST(
                        EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - '{{ data_interval_end }}'::timestamptz)),
                        0
                    ),
                    CURRENT_TIMESTAMP
                )
                ON CONFLICT (run_date, pipeline_name) DO UPDATE SET
                    batch_id = EXCLUDED.batch_id,
                    status = EXCLUDED.status,
                    records_processed = EXCLUDED.records_processed,
                    quarantined_records = EXCLUDED.quarantined_records,
                    run_duration = EXCLUDED.run_duration,
                    created_at = EXCLUDED.created_at;
            """,
        )

        record_dq_metrics_task = SQLExecuteQueryOperator(
            task_id="record_data_quality_metrics",
            conn_id="postgres_default",
            sql="""
                INSERT INTO analytics.data_quality_metrics (
                    batch_id,
                    table_name,
                    metric_name,
                    metric_value,
                    threshold_value,
                    status,
                    check_date
                )
                SELECT
                    '{{ ds_nodash }}',
                    'staging_quarantine.customers_dlq',
                    'quarantined_row_count',
                    COUNT(*)::numeric,
                    500.0,
                    CASE WHEN COUNT(*) <= 500 THEN 'PASS' ELSE 'WARN' END,
                    '{{ ds }}'::date
                FROM staging_quarantine.customers_dlq
                WHERE _batch_id = '{{ ds_nodash }}'
                ON CONFLICT (batch_id, table_name, metric_name) DO UPDATE SET
                    metric_value = EXCLUDED.metric_value,
                    status = EXCLUDED.status,
                    created_at = CURRENT_TIMESTAMP;
            """,
        )

        update_lineage_task >> record_dq_metrics_task

    data_gen_group >> el_group >> transform_group >> audit_group
