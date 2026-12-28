# Customer 360 & Risk Scoring Data Warehouse

A **Well-Architected** end-to-end ELT Data Warehouse for Customer 360 analytics and credit risk scoring built with **PySpark 3.5.1**, **Apache Airflow 2.10**, **dbt Core**, **PostgreSQL 15**, and **Metabase** — designed against the **6 Pillars of the AWS Well-Architected Framework**.

---

## Architecture

```mermaid
flowchart LR
    subgraph Source["Data Source"]
        Faker["Faker Data Generator\n(Dirty + Incremental Batches)"]
    end

    subgraph EL["Extract & Load (PySpark | Role: etl_writer)"]
        Spark["Explicit StructType\nPERMISSIVE Parsing"]
        DLQ[("staging_quarantine.*_dlq\n(Dirty Records + Reason)")]
    end

    subgraph DWH["PostgreSQL 15 (Isolated DBs + RBAC)"]
        STG[("staging.*\nIdempotent Batch Tables")]
        WH[("warehouse.*\nIncremental Fact + Dimensions")]
        SNAP[("snapshots.*\nSCD Type 2 Risk & Credit History")]
        AN[("analytics.*\ncustomer_360 + PII-Masked Views")]
    end

    subgraph Orch["Apache Airflow 2.10 (DB: airflow_meta)"]
        DAG["Generate -> Spark EL -> dbt build + snapshot -> Audit"]
    end

    subgraph Serving["BI Serving (Role: bi_readonly)"]
        Metabase["Metabase (DB: metabase_meta)"]
    end

    Faker --> Spark
    Spark -->|Valid Rows| STG
    Spark -->|Invalid Rows| DLQ
    STG -->|"dbt Core (Role: dbt_runner)"| WH --> AN
    AN --> SNAP
    AN -->|PII-Masked Views Only| Metabase
    DAG -.->|Orchestrates| Spark
    DAG -.->|Orchestrates| WH
```

---

## AWS Well-Architected Framework Highlights

| Pillar | Implementation in `customer360-risk` | AWS Equivalent |
| :--- | :--- | :--- |
| **Operational Excellence** | Single source of truth in dbt (removed duplicate Spark/PLpgSQL risk logic), deterministic `uv.lock` Docker builds, real `Makefile` quality targets, GitHub Actions CI (`ruff`, `sqlfluff`, `pytest`, live Postgres `dbt build & snapshot`). | CodePipeline + MWAA + dbt Cloud |
| **Security** | Zero hardcoded credentials (`.env` + Airflow Connections), RBAC least-privilege Postgres roles (`etl_writer`, `dbt_runner`, `bi_readonly`), PII masking view (`analytics.v_customer_360_masked`) for BI, internal-only DB/Spark ports in production compose. | IAM + Secrets Manager + Lake Formation PII Masking |
| **Reliability** | Isolated logical databases (`customer360_dw`, `airflow_meta`, `metabase_meta`), explicit `StructType` + `PERMISSIVE` Quarantine/DLQ tables, idempotent `_batch_id` deletes before append, exponential backoff retries, SCD Type 2 snapshots. | RDS Isolation + S3 Quarantine + Redshift MERGE |
| **Performance Efficiency** | Single-pass CSV reads (no `inferSchema`), cached Clean/DLQ splits, batched JDBC writes (`batchsize=10000`), incremental `fact_transactions` scoped to affected customers. | Glue Spark + Redshift Incremental |
| **Cost Optimization** | Right-sized container memory/CPU limits, Alpine Postgres image, single-engine SQL transforms in dbt. | Right-sized Redshift / Serverless |
| **Sustainability** | Eliminated duplicate ETL scripts and daily full-refresh scans on transaction facts. | Incremental Processing |

---

## Quick Start (Local Development)

```bash
# 1. Create .env from template and set passwords + Fernet key
cp .env.example .env

# 2. Start all services (Postgres, Airflow, Spark, Metabase)
make docker-up

# 3. Initialize Airflow metadata DB (first time only)
docker compose -f docker-compose.local.yml exec airflow-webserver airflow db migrate
docker compose -f docker-compose.local.yml exec airflow-webserver airflow users create \
  --username admin --firstname Admin --lastname User --role Admin \
  --email admin@example.com --password admin
```

### Access Services (Local)
- **Airflow UI**: http://localhost:8080
- **Metabase**: http://localhost:3000 (connect to `customer360_dw` using the least-privilege `bi_readonly` role)
- **Spark Master UI**: http://localhost:8081

---

## Testing & Quality

```bash
make install   # uv sync --dev
make quality   # ruff check + ruff format --check + sqlfluff lint + pytest
```
