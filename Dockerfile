FROM apache/airflow:2.10.4-python3.11

USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        openjdk-17-jdk-headless \
        curl \
        git \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Install uv for deterministic dependency export from uv.lock
COPY --from=ghcr.io/astral-sh/uv:0.6.6 /uv /usr/local/bin/uv

ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH="${JAVA_HOME}/bin:${PATH}"

USER airflow
WORKDIR /opt/airflow

# Copy lockfile and project manifest for reproducible builds
COPY --chown=airflow:root pyproject.toml uv.lock ./

# Export pinned dependencies from uv.lock (keeping base image's apache-airflow 2.10 intact)
RUN uv export --frozen --no-dev --no-hashes --no-emit-project -o /tmp/requirements.txt && \
    grep -Ev '^(apache-airflow|apache-airflow-core|apache-airflow-task-sdk)==' /tmp/requirements.txt > /tmp/requirements-filtered.txt && \
    pip install --no-cache-dir -r /tmp/requirements-filtered.txt && \
    rm -f /tmp/requirements.txt /tmp/requirements-filtered.txt
