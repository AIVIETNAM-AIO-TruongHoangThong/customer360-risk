FROM apache/airflow:2.7.3-python3.11

USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends curl && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Install uv
COPY --from=ghcr.io/astral-sh/uv:0.6.6 /uv /usr/local/bin/uv

USER airflow
WORKDIR /opt/airflow

COPY --chown=airflow:root pyproject.toml .

# Install data generation & Airflow Docker/Postgres providers into Airflow's Python environment
RUN pip install --no-cache-dir \
    "faker>=20.1.0" \
    "pandas>=1.5.3" \
    "numpy<2.0.0" \
    "psycopg2-binary==2.9.9" \
    "apache-airflow-providers-docker>=3.9.0" \
    "apache-airflow-providers-postgres>=5.7.0"
