"""Unit tests validating Apache SeaTunnel 2.3.13 job configs, CSV schema order, and DAG setup."""

import re
from pathlib import Path

from scripts.generate_data import Customer360DataGenerator

ROOT = Path(__file__).resolve().parents[1]
JOBS_DIR = ROOT / "seatunnel" / "jobs"


def _extract_schema_fields(conf_text: str) -> list[str]:
    match = re.search(r"fields\s*\{(.*?)\}", conf_text, flags=re.DOTALL)
    assert match is not None, "Missing schema.fields block in SeaTunnel config"
    fields = []
    for line in match.group(1).splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        fields.append(stripped.split("=")[0].strip())
    return fields


def test_seatunnel_schema_matches_generated_csv_column_order(tmp_path):
    """Ensure SeaTunnel LocalFile CSV schema order matches DataFrames produced by generate_data.py."""
    gen = Customer360DataGenerator(num_customers=5, num_transactions_per_customer=3)
    gen.generate_all(output_dir=str(tmp_path))

    expected_columns = {
        "customers_ingestion.conf": list(gen.customers_df.columns),
        "transactions_ingestion.conf": list(gen.transactions_df.columns),
        "credit_scores_ingestion.conf": list(gen.credit_scores_df.columns),
    }

    for filename, expected in expected_columns.items():
        conf_text = (JOBS_DIR / filename).read_text(encoding="utf-8")
        actual = _extract_schema_fields(conf_text)
        assert actual == expected, (
            f"Column order mismatch in {filename}: {actual} != {expected}"
        )


def test_seatunnel_configs_use_v2_3_syntax_and_safe_modes():
    for filename in (
        "customers_ingestion.conf",
        "transactions_ingestion.conf",
        "credit_scores_ingestion.conf",
    ):
        text = (JOBS_DIR / filename).read_text(encoding="utf-8")
        assert "plugin_output" in text
        assert "plugin_input" in text
        assert 'data_save_mode = "DROP_DATA"' in text
        assert 'driver = "org.postgresql.Driver"' in text

    txns_text = (JOBS_DIR / "transactions_ingestion.conf").read_text(encoding="utf-8")
    assert 'datetime_format = "yyyy-MM-dd HH:mm:ss"' in txns_text


def test_seatunnel_dockerfile_and_dag_command():
    st_dockerfile = (ROOT / "docker" / "seatunnel" / "Dockerfile").read_text(
        encoding="utf-8"
    )
    assert "apache/seatunnel:2.3.13" in st_dockerfile
    assert "postgresql-" in st_dockerfile
    assert "install-plugin.sh 2.3.13" in st_dockerfile

    dag_text = (ROOT / "dags" / "customer360_pipeline.py").read_text(encoding="utf-8")
    assert "-m local" in dag_text
    assert "-e local" not in dag_text
    assert "customer360-seatunnel:2.3.13" in dag_text
