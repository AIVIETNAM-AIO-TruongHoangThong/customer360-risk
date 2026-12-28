# Makefile for Customer 360 Risk Scoring Project

.PHONY: help install test lint format sql-lint quality data data-small data-large \
        clean-data docker-up docker-down docker-logs dbt-build dbt-test \
        tf-init tf-fmt tf-validate tf-plan clean

help:
	@echo "Customer 360 Risk Scoring Project - Available Commands"
	@echo "======================================================"
	@echo "  make install      Install dependencies via uv"
	@echo "  make test         Run PySpark unit tests"
	@echo "  make lint         Lint Python code with ruff"
	@echo "  make format       Format Python code with ruff"
	@echo "  make sql-lint     Lint dbt SQL models with sqlfluff"
	@echo "  make quality      Run lint + format check + sql-lint + tests"
	@echo "  make docker-up    Start local Docker Compose stack"
	@echo "  make docker-down  Stop local Docker Compose stack"
	@echo "  make dbt-build    Run dbt deps, build, and snapshot inside Airflow"

install:
	uv sync --dev

test:
	uv run pytest tests/ -v --cov=spark_jobs

lint:
	uv run ruff check scripts/ spark_jobs/ dags/ tests/

format:
	uv run ruff format scripts/ spark_jobs/ dags/ tests/

sql-lint:
	uv run sqlfluff lint dbt/models/ dbt/tests/

quality:
	uv run ruff check scripts/ spark_jobs/ dags/ tests/
	uv run ruff format --check scripts/ spark_jobs/ dags/ tests/
	uv run sqlfluff lint dbt/models/ dbt/tests/
	uv run pytest tests/ -v

data:
	docker compose -f docker-compose.local.yml exec airflow-webserver \
		python /opt/airflow/scripts/generate_data.py --customers 10000 --transactions 50 --output /opt/airflow/data/raw

data-small:
	docker compose -f docker-compose.local.yml exec airflow-webserver \
		python /opt/airflow/scripts/generate_data.py --customers 1000 --transactions 20 --output /opt/airflow/data/raw

data-large:
	docker compose -f docker-compose.local.yml exec airflow-webserver \
		python /opt/airflow/scripts/generate_data.py --customers 100000 --transactions 100 --output /opt/airflow/data/raw

clean-data:
	rm -f data/raw/*.csv

docker-up:
	docker compose -f docker-compose.local.yml up -d --build

docker-down:
	docker compose -f docker-compose.local.yml down

docker-logs:
	docker compose -f docker-compose.local.yml logs -f

dbt-build:
	docker compose -f docker-compose.local.yml exec airflow-webserver \
		bash -c "dbt deps --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt && dbt build --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt && dbt snapshot --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt"

dbt-test:
	docker compose -f docker-compose.local.yml exec airflow-webserver \
		dbt test --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt

# Terraform IaC targets (Dokploy)
tf-init:
	terraform -chdir=terraform init

tf-fmt:
	terraform -chdir=terraform fmt -recursive

tf-validate:
	terraform -chdir=terraform fmt -check -recursive && \
	terraform -chdir=terraform init -backend=false && \
	terraform -chdir=terraform validate

tf-plan:
	terraform -chdir=terraform plan

clean:
	find . -type f -name "*.pyc" -delete
	find . -type d -name "__pycache__" -delete
	find . -type d -name ".pytest_cache" -exec rm -rf {} +
	rm -rf dbt/target dbt/dbt_packages
