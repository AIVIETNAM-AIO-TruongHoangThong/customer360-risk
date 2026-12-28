"""
spark_jobs/ingestion_etl.py
---------------------------
Well-Architected PySpark Batch Ingestion Engine (Extract & Load):
- Security: Credentials read strictly from environment variables (Least-Privilege etl_writer role).
- Reliability: Explicit StructType schemas, PERMISSIVE parsing, Quarantine/DLQ routing, idempotent batch writes.
- Performance: Single-pass CSV read (no inferSchema), cached clean/DLQ splits, batched JDBC writes.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from datetime import UTC, datetime

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.storagelevel import StorageLevel


class _JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        return json.dumps(
            {
                "timestamp": datetime.now(UTC).isoformat(),
                "level": record.levelname,
                "logger": record.name,
                "message": record.getMessage(),
            }
        )


def _configure_logger(name: str) -> logging.Logger:
    log = logging.getLogger(name)
    if not log.handlers:
        handler = logging.StreamHandler(sys.stdout)
        if os.getenv("LOG_FORMAT", "text").lower() == "json":
            handler.setFormatter(_JsonFormatter())
        else:
            handler.setFormatter(
                logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
            )
        log.addHandler(handler)
    log.setLevel(getattr(logging, os.getenv("LOG_LEVEL", "INFO").upper(), logging.INFO))
    return log


logger = _configure_logger(__name__)

# =============================================================================
# Explicit Schemas (Avoid 2-pass inferSchema and preserve string codes like zip_code)
# =============================================================================
CUSTOMERS_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), True),
        StructField("name", StringType(), True),
        StructField("date_of_birth", DateType(), True),
        StructField("address", StringType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("zip_code", StringType(), True),
        StructField("phone", StringType(), True),
        StructField("email", StringType(), True),
        StructField("annual_income", DoubleType(), True),
        StructField("job_title", StringType(), True),
        StructField("employment_status", StringType(), True),
        StructField("marital_status", StringType(), True),
        StructField("created_date", DateType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)

TRANSACTIONS_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("transaction_type", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("merchant_name", StringType(), True),
        StructField("merchant_category", StringType(), True),
        StructField("location_city", StringType(), True),
        StructField("location_state", StringType(), True),
        StructField("is_weekend", BooleanType(), True),
        StructField("is_online", BooleanType(), True),
        StructField("hour", IntegerType(), True),
        StructField("is_fraud", BooleanType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)

CREDIT_SCORES_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), True),
        StructField("credit_score", IntegerType(), True),
        StructField("score_date", DateType(), True),
        StructField("credit_history_length", IntegerType(), True),
        StructField("number_of_accounts", IntegerType(), True),
        StructField("total_debt", DoubleType(), True),
        StructField("credit_utilization", DoubleType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)


class SparkIngestionETL:
    def __init__(
        self,
        postgres_url: str,
        postgres_properties: dict[str, str],
        spark: SparkSession | None = None,
    ) -> None:
        self._owns_spark = spark is None
        self.spark = spark or (
            SparkSession.builder.appName("Customer360-Spark-Ingestion")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
            .getOrCreate()
        )
        self.postgres_url = postgres_url
        self.postgres_properties = postgres_properties
        self.spark.sparkContext.setLogLevel("WARN")

    @staticmethod
    def validate_dataframe(
        df: DataFrame, table_name: str, required_columns: list[str]
    ) -> DataFrame:
        """Ensure required schema columns exist before processing."""
        missing_cols = set(required_columns) - set(df.columns)
        if missing_cols:
            raise ValueError(f"Missing required columns in {table_name}: {missing_cols}")
        return df

    @staticmethod
    def split_customers_clean_and_dlq(
        df: DataFrame, batch_id: str, source_file: str
    ) -> tuple[DataFrame, DataFrame]:
        """Separate valid customer records from dirty records (null email/ID, corrupt, duplicate ID)."""
        base = df
        if "_corrupt_record" not in base.columns:
            base = base.withColumn("_corrupt_record", F.lit(None).cast(StringType()))

        cleaned = base.select(
            F.trim(F.col("customer_id")).alias("customer_id"),
            F.trim(F.col("name")).alias("name"),
            F.col("date_of_birth").cast(DateType()).alias("date_of_birth"),
            F.trim(F.col("address")).alias("address"),
            F.trim(F.col("city")).alias("city"),
            F.trim(F.col("state")).alias("state"),
            F.trim(F.col("zip_code")).alias("zip_code"),
            F.trim(F.col("phone")).alias("phone"),
            F.lower(F.trim(F.col("email"))).alias("email"),
            F.col("annual_income").cast(DoubleType()).alias("annual_income"),
            F.trim(F.col("job_title")).alias("job_title"),
            F.trim(F.col("employment_status")).alias("employment_status"),
            F.trim(F.col("marital_status")).alias("marital_status"),
            F.col("created_date").cast(DateType()).alias("created_date"),
            F.col("_corrupt_record"),
        )

        # Detect duplicate customer_id within the same batch
        dup_window = Window.partitionBy("customer_id").orderBy(
            F.col("created_date").desc_nulls_last(), F.col("email").asc_nulls_last()
        )
        with_rn = cleaned.withColumn("_rn", F.row_number().over(dup_window))

        error_reason = (
            F.when(F.col("_corrupt_record").isNotNull(), F.lit("CORRUPT_CSV_RECORD"))
            .when(
                F.col("customer_id").isNull() | (F.col("customer_id") == ""),
                F.lit("NULL_CUSTOMER_ID"),
            )
            .when(F.col("name").isNull() | (F.col("name") == ""), F.lit("NULL_NAME"))
            .when(F.col("email").isNull() | (F.col("email") == ""), F.lit("NULL_EMAIL"))
            .when(F.col("_rn") > 1, F.lit("DUPLICATE_CUSTOMER_ID"))
        )

        tagged = with_rn.withColumn("_error_reason", error_reason)

        clean_df = (
            tagged.filter(F.col("_error_reason").isNull())
            .drop("_corrupt_record", "_rn", "_error_reason")
            .withColumn("_batch_id", F.lit(batch_id))
            .withColumn("_source_file", F.lit(source_file))
            .withColumn("_data_source", F.lit("synthetic_generator"))
            .withColumn("ingestion_timestamp", F.current_timestamp())
        )

        dlq_df = tagged.filter(F.col("_error_reason").isNotNull()).select(
            F.col("customer_id"),
            F.col("name"),
            F.col("email"),
            F.col("_corrupt_record"),
            F.col("_error_reason"),
            F.lit(batch_id).alias("_batch_id"),
            F.lit(source_file).alias("_source_file"),
            F.current_timestamp().alias("ingestion_timestamp"),
        )
        return clean_df, dlq_df

    @staticmethod
    def split_transactions_clean_and_dlq(
        df: DataFrame, batch_id: str, source_file: str
    ) -> tuple[DataFrame, DataFrame]:
        """Separate valid transaction records from dirty records (null IDs, non-positive amount, corrupt)."""
        base = df
        if "_corrupt_record" not in base.columns:
            base = base.withColumn("_corrupt_record", F.lit(None).cast(StringType()))

        cleaned = base.select(
            F.trim(F.col("transaction_id")).alias("transaction_id"),
            F.trim(F.col("customer_id")).alias("customer_id"),
            F.trim(F.col("transaction_type")).alias("transaction_type"),
            F.col("amount").cast(DoubleType()).alias("amount"),
            F.col("timestamp").cast(TimestampType()).alias("timestamp"),
            F.trim(F.col("merchant_name")).alias("merchant_name"),
            F.trim(F.col("merchant_category")).alias("merchant_category"),
            F.trim(F.col("location_city")).alias("location_city"),
            F.trim(F.col("location_state")).alias("location_state"),
            F.col("is_weekend").cast(BooleanType()).alias("is_weekend"),
            F.col("hour").cast(IntegerType()).alias("hour"),
            F.col("is_online").cast(BooleanType()).alias("is_online"),
            F.col("is_fraud").cast(BooleanType()).alias("is_fraud"),
            F.col("_corrupt_record"),
        )

        error_reason = (
            F.when(F.col("_corrupt_record").isNotNull(), F.lit("CORRUPT_CSV_RECORD"))
            .when(
                F.col("transaction_id").isNull() | (F.col("transaction_id") == ""),
                F.lit("NULL_TRANSACTION_ID"),
            )
            .when(
                F.col("customer_id").isNull() | (F.col("customer_id") == ""),
                F.lit("NULL_CUSTOMER_ID"),
            )
            .when(F.col("amount").isNull() | (F.col("amount") <= 0), F.lit("NON_POSITIVE_AMOUNT"))
            .when(F.col("timestamp").isNull(), F.lit("NULL_TIMESTAMP"))
        )

        tagged = cleaned.withColumn("_error_reason", error_reason)

        clean_df = (
            tagged.filter(F.col("_error_reason").isNull())
            .drop("_corrupt_record", "_error_reason")
            .withColumn("_batch_id", F.lit(batch_id))
            .withColumn("_source_file", F.lit(source_file))
            .withColumn("ingestion_timestamp", F.current_timestamp())
        )

        dlq_df = tagged.filter(F.col("_error_reason").isNotNull()).select(
            F.col("transaction_id"),
            F.col("customer_id"),
            F.col("amount"),
            F.col("_corrupt_record"),
            F.col("_error_reason"),
            F.lit(batch_id).alias("_batch_id"),
            F.lit(source_file).alias("_source_file"),
            F.current_timestamp().alias("ingestion_timestamp"),
        )
        return clean_df, dlq_df

    @staticmethod
    def split_credit_scores_clean_and_dlq(
        df: DataFrame, batch_id: str, source_file: str
    ) -> tuple[DataFrame, DataFrame]:
        """Separate valid credit scores (300-850) from out-of-range or malformed records."""
        base = df
        if "_corrupt_record" not in base.columns:
            base = base.withColumn("_corrupt_record", F.lit(None).cast(StringType()))

        cleaned = base.select(
            F.trim(F.col("customer_id")).alias("customer_id"),
            F.col("credit_score").cast(IntegerType()).alias("credit_score"),
            F.col("score_date").cast(DateType()).alias("score_date"),
            F.col("credit_history_length").cast(IntegerType()).alias("credit_history_length"),
            F.col("number_of_accounts").cast(IntegerType()).alias("number_of_accounts"),
            F.col("total_debt").cast(DoubleType()).alias("total_debt"),
            F.col("credit_utilization").cast(DoubleType()).alias("credit_utilization"),
            F.col("_corrupt_record"),
        )

        error_reason = (
            F.when(F.col("_corrupt_record").isNotNull(), F.lit("CORRUPT_CSV_RECORD"))
            .when(
                F.col("customer_id").isNull() | (F.col("customer_id") == ""),
                F.lit("NULL_CUSTOMER_ID"),
            )
            .when(
                F.col("credit_score").isNull() | ~F.col("credit_score").between(300, 850),
                F.lit("INVALID_CREDIT_SCORE_RANGE"),
            )
        )

        tagged = cleaned.withColumn("_error_reason", error_reason)

        clean_df = (
            tagged.filter(F.col("_error_reason").isNull())
            .drop("_corrupt_record", "_error_reason")
            .withColumn("_batch_id", F.lit(batch_id))
            .withColumn("_source_file", F.lit(source_file))
            .withColumn("ingestion_timestamp", F.current_timestamp())
        )

        dlq_df = tagged.filter(F.col("_error_reason").isNotNull()).select(
            F.col("customer_id"),
            F.col("credit_score"),
            F.col("_corrupt_record"),
            F.col("_error_reason"),
            F.lit(batch_id).alias("_batch_id"),
            F.lit(source_file).alias("_source_file"),
            F.current_timestamp().alias("ingestion_timestamp"),
        )
        return clean_df, dlq_df

    def _delete_existing_batch(self, full_table_name: str, batch_id: str) -> None:
        """Delete any previously loaded rows for batch_id to guarantee idempotent re-runs."""
        conn = self.spark._sc._gateway.jvm.java.sql.DriverManager.getConnection(
            self.postgres_url,
            self.postgres_properties["user"],
            self.postgres_properties["password"],
        )
        try:
            pstmt = conn.prepareStatement(f"DELETE FROM {full_table_name} WHERE _batch_id = ?")
            pstmt.setString(1, batch_id)
            deleted = pstmt.executeUpdate()
            pstmt.close()
            if deleted > 0:
                logger.info(
                    f"Idempotent cleanup: deleted {deleted} existing rows in {full_table_name} for batch {batch_id}"
                )
        finally:
            conn.close()

    def _write_jdbc_append(self, df: DataFrame, full_table_name: str, batch_id: str) -> None:
        self._delete_existing_batch(full_table_name, batch_id)
        (
            df.write.format("jdbc")
            .option("url", self.postgres_url)
            .option("dbtable", full_table_name)
            .option("user", self.postgres_properties["user"])
            .option("password", self.postgres_properties["password"])
            .option("driver", self.postgres_properties["driver"])
            .option("batchsize", "10000")
            .mode("append")
            .save()
        )

    def _read_csv_with_schema(self, csv_path: str, schema: StructType) -> DataFrame:
        return (
            self.spark.read.option("header", "true")
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .option("encoding", "UTF-8")
            .schema(schema)
            .csv(csv_path)
        )

    def ingest_customers(self, csv_path: str, batch_id: str) -> dict[str, int]:
        logger.info(f"Ingesting customers from {csv_path} (batch_id={batch_id})")
        raw_df = self._read_csv_with_schema(csv_path, CUSTOMERS_SCHEMA)
        self.validate_dataframe(raw_df, "customers", ["customer_id", "name", "email"])

        clean_df, dlq_df = self.split_customers_clean_and_dlq(raw_df, batch_id, csv_path)
        clean_df.persist(StorageLevel.MEMORY_AND_DISK)
        dlq_df.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            self._write_jdbc_append(clean_df, "staging.customers", batch_id)
            self._write_jdbc_append(dlq_df, "staging_quarantine.customers_dlq", batch_id)
            counts = {"clean": clean_df.count(), "dlq": dlq_df.count()}
            logger.info(f"Customers ingested: clean={counts['clean']}, quarantined={counts['dlq']}")
            return counts
        finally:
            clean_df.unpersist()
            dlq_df.unpersist()

    def ingest_transactions(self, csv_path: str, batch_id: str) -> dict[str, int]:
        logger.info(f"Ingesting transactions from {csv_path} (batch_id={batch_id})")
        raw_df = self._read_csv_with_schema(csv_path, TRANSACTIONS_SCHEMA)
        self.validate_dataframe(raw_df, "transactions", ["transaction_id", "customer_id", "amount"])

        clean_df, dlq_df = self.split_transactions_clean_and_dlq(raw_df, batch_id, csv_path)
        clean_df.persist(StorageLevel.MEMORY_AND_DISK)
        dlq_df.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            self._write_jdbc_append(clean_df, "staging.transactions", batch_id)
            self._write_jdbc_append(dlq_df, "staging_quarantine.transactions_dlq", batch_id)
            counts = {"clean": clean_df.count(), "dlq": dlq_df.count()}
            logger.info(
                f"Transactions ingested: clean={counts['clean']}, quarantined={counts['dlq']}"
            )
            return counts
        finally:
            clean_df.unpersist()
            dlq_df.unpersist()

    def ingest_credit_scores(self, csv_path: str, batch_id: str) -> dict[str, int]:
        logger.info(f"Ingesting credit scores from {csv_path} (batch_id={batch_id})")
        raw_df = self._read_csv_with_schema(csv_path, CREDIT_SCORES_SCHEMA)
        self.validate_dataframe(raw_df, "credit_scores", ["customer_id", "credit_score"])

        clean_df, dlq_df = self.split_credit_scores_clean_and_dlq(raw_df, batch_id, csv_path)
        clean_df.persist(StorageLevel.MEMORY_AND_DISK)
        dlq_df.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            self._write_jdbc_append(clean_df, "staging.credit_scores", batch_id)
            self._write_jdbc_append(dlq_df, "staging_quarantine.credit_scores_dlq", batch_id)
            counts = {"clean": clean_df.count(), "dlq": dlq_df.count()}
            logger.info(
                f"Credit scores ingested: clean={counts['clean']}, quarantined={counts['dlq']}"
            )
            return counts
        finally:
            clean_df.unpersist()
            dlq_df.unpersist()

    def run_ingestion(self, data_dir: str, batch_id: str) -> dict[str, dict[str, int]]:
        try:
            logger.info(f"Starting Spark ingestion for batch_id={batch_id}")
            summary = {
                "customers": self.ingest_customers(f"{data_dir}/customers.csv", batch_id),
                "transactions": self.ingest_transactions(f"{data_dir}/transactions.csv", batch_id),
                "credit_scores": self.ingest_credit_scores(
                    f"{data_dir}/credit_scores.csv", batch_id
                ),
            }
            logger.info(f"Ingestion completed successfully: {summary}")
            return summary
        except Exception as exc:
            logger.error(f"Ingestion failed for batch_id={batch_id}: {exc}")
            raise
        finally:
            if self._owns_spark:
                self.spark.stop()


def build_postgres_config_from_env() -> tuple[str, dict[str, str]]:
    """Build JDBC URL and least-privilege credentials from environment variables."""
    host = os.getenv("POSTGRES_HOST", "postgres")
    port = os.getenv("POSTGRES_PORT", "5432")
    dbname = os.getenv("POSTGRES_DB", "customer360_dw")
    user = os.getenv("ETL_WRITER_USER", "etl_writer")
    password = os.getenv("ETL_WRITER_PASSWORD")
    if not password:
        raise RuntimeError(
            "ETL_WRITER_PASSWORD environment variable is required (no hardcoded secrets)."
        )

    url = f"jdbc:postgresql://{host}:{port}/{dbname}"
    props = {
        "user": user,
        "password": password,
        "driver": "org.postgresql.Driver",
    }
    return url, props


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Customer360 PySpark Ingestion ETL")
    parser.add_argument(
        "data_dir",
        nargs="?",
        default=os.getenv("AIRFLOW_DATA_DIR", "/opt/airflow/data/raw"),
        help="Directory containing customers.csv, transactions.csv, credit_scores.csv",
    )
    parser.add_argument(
        "--batch-id",
        default=datetime.now(UTC).strftime("%Y%m%d"),
        help="Idempotent batch identifier (e.g. Airflow ds_nodash)",
    )
    return parser.parse_args(argv)


def main() -> None:
    args = parse_args()
    postgres_url, postgres_properties = build_postgres_config_from_env()
    etl = SparkIngestionETL(postgres_url, postgres_properties)
    etl.run_ingestion(args.data_dir, args.batch_id)


if __name__ == "__main__":
    main()
