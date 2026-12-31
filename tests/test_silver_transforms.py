from datetime import datetime
import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql.types import StructField, StructType, StringType, TimestampType
from pyspark.sql import functions as F
import os
import sys

from src.banking_etl.silver_transforms import SilverTransformer


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """Creates a local SparkSession with Delta Lake enabled for fast CI testing."""
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    warehouse_dir = str(tmp_path_factory.mktemp("spark_warehouse"))
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("silver-scd2-pytest")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", warehouse_dir)
        .config("spark.ui.enabled", "false")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()


@pytest.fixture
def scd2_env(spark):
    """Sets up isolated Bronze/Silver schemas and returns a configured SilverTransformer."""
    catalog = "spark_catalog"
    bronze = "test_bronze"
    silver = "test_silver"

    spark.sql(f"DROP SCHEMA IF EXISTS {bronze} CASCADE")
    spark.sql(f"DROP SCHEMA IF EXISTS {silver} CASCADE")
    spark.sql(f"CREATE SCHEMA {bronze}")
    spark.sql(f"CREATE SCHEMA {silver}")

    transformer = SilverTransformer(
        spark=spark, catalog=catalog, bronze_schema=bronze, silver_schema=silver
    )
    yield transformer, f"{bronze}.customers_raw", f"{silver}.customers_clean", f"{silver}.quarantine_customers"

    spark.sql(f"DROP SCHEMA IF EXISTS {bronze} CASCADE")
    spark.sql(f"DROP SCHEMA IF EXISTS {silver} CASCADE")


def _write_bronze_batch(spark: SparkSession, table_name: str, rows: list[tuple]) -> None:
    schema = StructType(
        [
            StructField("customer_id", StringType(), True),
            StructField("full_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("iban", StringType(), True),
            StructField("updated_at", TimestampType(), True),
            StructField("_ingested_at", TimestampType(), True),
            StructField("_rescued_data", StringType(), True),
            StructField("_source_file", StringType(), True),
            StructField("op_type", StringType(), True),
        ]
    )
    df = spark.createDataFrame(rows, schema=schema)
    df.write.format("delta").mode("append").saveAsTable(table_name)


def test_scd2_change_noop_quarantine_and_late_arrival(spark, scd2_env):
    """
    End-to-end stateful test verifying:
    1. Initial load & quarantine routing of corrupt rows
    2. Attribute change expires old row & inserts new current row
    3. Unchanged re-ingestion (no-op) creates zero new rows
    4. Late-arriving historical update splits the enclosing timeline slice without touching is_current
    """
    transformer, bronze_tbl, silver_tbl, quarantine_tbl = scd2_env

    # --- BATCH 1: Initial customer + 1 corrupt rescued row ---
    batch_1 = [
        (
            "CUST-001", "Jan de Vries", "Utrecht", "nl91abna0417164300",
            datetime(2026, 10, 1, 9, 0), datetime(2026, 10, 1, 9, 5), None, "file1.json", "I"
        ),
        (
            "CUST-BAD", "Corrupt Row", "Utrecht", "NL00INVALID",
            datetime(2026, 10, 1, 9, 0), datetime(2026, 10, 1, 9, 5), '{"bad_col": "xyz"}', "file1.json","I"
        ),
    ]
    _write_bronze_batch(spark, bronze_tbl, batch_1)
    transformer.curate_customers()

    silver_df = spark.table(silver_tbl)
    assert silver_df.count() == 1
    assert spark.table(quarantine_tbl).count() == 1
    assert silver_df.select("iban").first()["iban"] == "NL91ABNA0417164300"  # Standardized uppercase

    # --- BATCH 2: City changes to Amsterdam (valid SCD2 change) + No-op re-ingestion ---
    batch_2 = [
        (
            "CUST-001", "Jan de Vries", "Amsterdam", "NL91ABNA0417164300",
            datetime(2026, 12, 15, 12, 0), datetime(2026, 12, 15, 12, 5), None, "file2.json","I"
        ),
    ]
    _write_bronze_batch(spark, bronze_tbl, batch_2)
    transformer.curate_customers()

    # Send an identical no-op re-export with a newer timestamp
    batch_2_noop = [
        (
            "CUST-001", "Jan de Vries", "Amsterdam", "NL91ABNA0417164300",
            datetime(2026, 12, 16, 8, 0), datetime(2026, 12, 16, 8, 5), None, "file3.json","I"
        ),
    ]
    _write_bronze_batch(spark, bronze_tbl, batch_2_noop)
    transformer.curate_customers()

    versions = (
        spark.table(silver_tbl)
            .filter("customer_id = 'CUST-001'")
            .orderBy("effective_from")
            .select(
                "city",
                "is_current",
                "effective_from",
                F.col("effective_to").cast("string").alias("effective_to"),
            )
            .collect()
    )
    assert len(versions) == 2  # No-op was ignored!
    assert versions[0]["city"] == "Utrecht" and versions[0]["is_current"] is False
    assert versions[0]["effective_to"].startswith("2026-12-15 12:00:00")
    assert versions[1]["city"] == "Amsterdam" and versions[1]["is_current"] is True

    # --- BATCH 3: Out-of-order late backfill (Rotterdam on Nov 10, between Oct 1 and Dec 15) ---
    batch_3_late = [
        (
            "CUST-001", "Jan de Vries", "Rotterdam", "NL91ABNA0417164300",
            datetime(2026, 11, 10, 10, 0), datetime(2026, 12, 17, 9, 0), None, "file4_late.json","I"
        ),
    ]
    _write_bronze_batch(spark, bronze_tbl, batch_3_late)
    transformer.curate_customers()

    timeline = (
        spark.table(silver_tbl)
        .filter("customer_id = 'CUST-001'")
        .orderBy("effective_from")
        .select(
            "city",
            "is_current",
            "effective_from",
            F.col("effective_to").cast("string").alias("effective_to"),
        )
        .collect()
    )
    assert len(timeline) == 3
    # Slice 1: Utrecht (Oct 1 -> Nov 10)
    assert timeline[0]["city"] == "Utrecht"
    assert timeline[0]["effective_to"].startswith("2026-11-10 10:00:00")
    assert timeline[0]["is_current"] is False
    # Slice 2: Rotterdam (Nov 10 -> Dec 15)
    assert timeline[1]["city"] == "Rotterdam"
    assert timeline[1]["effective_to"].startswith("2026-12-15 12:00:00")
    assert timeline[1]["is_current"] is False
    # Slice 3: Amsterdam (Dec 15 -> 9999-12-31, still active!)
    assert timeline[2]["city"] == "Amsterdam"
    assert timeline[2]["is_current"] is True