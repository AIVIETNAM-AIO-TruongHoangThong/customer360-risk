import os
import sys
from datetime import date, datetime

import pytest
from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

from spark_jobs.ingestion_etl import (
    CREDIT_SCORES_SCHEMA,
    CUSTOMERS_SCHEMA,
    TRANSACTIONS_SCHEMA,
    SparkIngestionETL,
    build_postgres_config_from_env,
)


@pytest.fixture(scope="session")
def spark():
    # Prevent external host SPARK_HOME from conflicting with virtualenv PySpark 3.5.1
    spark_home = os.getenv("SPARK_HOME", "")
    if spark_home and not spark_home.startswith(sys.prefix):
        os.environ.pop("SPARK_HOME", None)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    session = (
        SparkSession.builder.appName("pytest-customer360-ingestion")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def etl_job(spark):
    return SparkIngestionETL(
        postgres_url="jdbc:postgresql://localhost:5432/dummy",
        postgres_properties={
            "user": "etl_writer",
            "password": "test_password",
            "driver": "org.postgresql.Driver",
        },
        spark=spark,
    )


def test_validate_dataframe_success(spark, etl_job):
    schema = StructType(
        [
            StructField("customer_id", StringType(), True),
            StructField("name", StringType(), True),
            StructField("email", StringType(), True),
        ]
    )
    data = [
        ("CUST-1", "John Doe", "john@example.com"),
        ("CUST-2", "Jane Smith", "jane@example.com"),
    ]
    df = spark.createDataFrame(data, schema)
    result_df = etl_job.validate_dataframe(df, "test_table", ["customer_id", "email"])
    assert_df_equality(result_df, df)


def test_validate_dataframe_missing_column(spark, etl_job):
    schema = StructType(
        [
            StructField("customer_id", StringType(), True),
            StructField("name", StringType(), True),
        ]
    )
    df = spark.createDataFrame([("CUST-1", "John Doe")], schema)
    with pytest.raises(ValueError, match="Missing required columns in test_table"):
        etl_job.validate_dataframe(df, "test_table", ["customer_id", "email"])


def test_split_customers_quarantines_null_email_and_duplicates(spark):
    rows = [
        # Valid customer
        (
            "CUST-001",
            " Alice Smith ",
            date(1990, 5, 10),
            "123 Main St",
            "Austin",
            "TX",
            "01234",
            "555-1111",
            " ALICE@EXAMPLE.COM ",
            80000.0,
            "Engineer",
            "Full-time",
            "Single",
            date(2023, 1, 1),
            None,
        ),
        # Duplicate customer_id (older created_date -> quarantined)
        (
            "CUST-001",
            "Alice Duplicate",
            date(1990, 5, 10),
            "123 Main St",
            "Austin",
            "TX",
            "01234",
            "555-1111",
            "alice_dup@example.com",
            80000.0,
            "Engineer",
            "Full-time",
            "Single",
            date(2022, 1, 1),
            None,
        ),
        # Missing email -> quarantined
        (
            "CUST-002",
            "Bob NoEmail",
            date(1985, 3, 20),
            "456 Oak Ave",
            "Boston",
            "MA",
            "02110",
            "555-2222",
            None,
            60000.0,
            "Analyst",
            "Full-time",
            "Married",
            date(2023, 2, 1),
            None,
        ),
    ]
    df = spark.createDataFrame(rows, CUSTOMERS_SCHEMA)

    clean_df, dlq_df = SparkIngestionETL.split_customers_clean_and_dlq(
        df, batch_id="20250101", source_file="customers.csv"
    )

    clean_rows = clean_df.collect()
    dlq_rows = {r["customer_id"]: r["_error_reason"] for r in dlq_df.collect()}

    assert len(clean_rows) == 1
    assert clean_rows[0]["customer_id"] == "CUST-001"
    assert clean_rows[0]["email"] == "alice@example.com"
    assert clean_rows[0]["zip_code"] == "01234"
    assert clean_rows[0]["_batch_id"] == "20250101"

    assert len(dlq_rows) == 2
    assert dlq_rows["CUST-001"] == "DUPLICATE_CUSTOMER_ID"
    assert dlq_rows["CUST-002"] == "NULL_EMAIL"


def test_split_transactions_quarantines_negative_amounts(spark):
    rows = [
        (
            "TXN-1",
            "CUST-001",
            "purchase",
            125.50,
            datetime(2025, 1, 1, 10, 0, 0),
            "Acme",
            "Retail",
            "Austin",
            "TX",
            False,
            True,
            10,
            False,
            None,
        ),
        (
            "TXN-2",
            "CUST-001",
            "purchase",
            -42.0,
            datetime(2025, 1, 1, 11, 0, 0),
            "Acme",
            "Retail",
            "Austin",
            "TX",
            False,
            True,
            11,
            False,
            None,
        ),
    ]
    df = spark.createDataFrame(rows, TRANSACTIONS_SCHEMA)

    clean_df, dlq_df = SparkIngestionETL.split_transactions_clean_and_dlq(
        df, batch_id="20250101", source_file="transactions.csv"
    )

    assert clean_df.count() == 1
    assert dlq_df.count() == 1
    assert dlq_df.first()["_error_reason"] == "NON_POSITIVE_AMOUNT"


def test_split_credit_scores_quarantines_out_of_range(spark):
    rows = [
        ("CUST-001", 720, date(2025, 1, 1), 10, 4, 15000.0, 0.25, None),
        ("CUST-002", 250, date(2025, 1, 1), 2, 1, 5000.0, 0.90, None),
        ("CUST-003", 920, date(2025, 1, 1), 15, 6, 1000.0, 0.05, None),
    ]
    df = spark.createDataFrame(rows, CREDIT_SCORES_SCHEMA)

    clean_df, dlq_df = SparkIngestionETL.split_credit_scores_clean_and_dlq(
        df, batch_id="20250101", source_file="credit_scores.csv"
    )

    assert clean_df.count() == 1
    assert clean_df.first()["customer_id"] == "CUST-001"
    assert dlq_df.count() == 2
    assert all(r["_error_reason"] == "INVALID_CREDIT_SCORE_RANGE" for r in dlq_df.collect())


def test_build_postgres_config_requires_password(monkeypatch):
    monkeypatch.delenv("ETL_WRITER_PASSWORD", raising=False)
    with pytest.raises(RuntimeError, match="ETL_WRITER_PASSWORD"):
        build_postgres_config_from_env()
