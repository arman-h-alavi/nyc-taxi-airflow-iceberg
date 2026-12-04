"""Processing functions for the NYC Yellow Taxi -> Apache Iceberg pipeline."""
import logging
import os
import re

log = logging.getLogger(__name__)

DATA_DIR = "/opt/airflow/data"
RAW_DIR = f"{DATA_DIR}/raw"
CLEAN_DIR = f"{DATA_DIR}/clean"
SQL_FILE = "/opt/airflow/dags/sql/daily_trips.sql"
TABLE = "iceberg.nyc_taxi.yellow_trips"


def check_month(month):
    """The month must look like 2025-10 (year, hyphen, month 01-12)."""
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", month):
        raise ValueError(f"Invalid month '{month}'. Expected format YYYY-MM, e.g. 2025-10")


def raw_path(month):
    return f"{RAW_DIR}/yellow_tripdata_{month}.parquet"


def clean_path(month):
    return f"{CLEAN_DIR}/yellow_tripdata_{month}_clean.parquet"


def get_spark(app_name):
    """Start a local Spark session that knows the Iceberg catalog."""
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.iceberg.type", "jdbc")
        .config("spark.sql.catalog.iceberg.uri", os.environ["ICEBERG_JDBC_URI"])
        .config("spark.sql.catalog.iceberg.jdbc.user", os.environ["ICEBERG_JDBC_USER"])
        .config("spark.sql.catalog.iceberg.jdbc.password", os.environ["ICEBERG_JDBC_PASSWORD"])
        .config("spark.sql.catalog.iceberg.warehouse", os.environ["ICEBERG_WAREHOUSE"])
        .getOrCreate()
    )


def ingest(month):
    """Stage 1: make sure the raw file of the month exists. It is never modified."""
    check_month(month)
    path = raw_path(month)
    if not os.path.isfile(path):
        raise FileNotFoundError(f"Raw file not found: {path}")
    log.info("Raw file kept unchanged: %s (%.1f MB)", path, os.path.getsize(path) / 1024 / 1024)
    return path


def clean(month):
    """Stage 2: compute duration (minutes), keep valid rows, log the counts."""
    from pyspark.sql import functions as F

    check_month(month)
    spark = get_spark("taxi-clean")
    try:
        df = spark.read.parquet(raw_path(month))
        df = df.withColumn(
            "duration_minutes",
            F.expr("timestampdiff(SECOND, tpep_pickup_datetime, tpep_dropoff_datetime) / 60.0"),
        )
        # Valid = both times exist (otherwise duration is NULL) and duration > 0.
        is_valid = F.coalesce(F.col("duration_minutes") > 0, F.lit(False))

        input_count = df.count()
        df.filter(is_valid).write.mode("overwrite").parquet(clean_path(month))
        valid_count = spark.read.parquet(clean_path(month)).count()
        rejected_count = input_count - valid_count

        log.info("Input records   : %d", input_count)
        log.info("Valid records   : %d", valid_count)
        log.info("Rejected records: %d", rejected_count)
        return {"input": input_count, "valid": valid_count, "rejected": rejected_count}
    finally:
        spark.stop()


def load_iceberg(month):
    """Stage 3: write the valid rows of the month into the Iceberg table (re-runnable)."""
    from pyspark.sql import functions as F

    check_month(month)
    spark = get_spark("taxi-load")
    try:
        df = spark.read.parquet(clean_path(month)).withColumn("source_month", F.lit(month))
        spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.nyc_taxi")
        if spark.catalog.tableExists(TABLE):
            # Atomically replace only the rows of this month -> no duplicates on re-run.
            df.writeTo(TABLE).overwrite(F.col("source_month") == month)
        else:
            df.writeTo(TABLE).partitionedBy(F.col("source_month")).create()

        month_rows = spark.sql(
            f"SELECT COUNT(*) FROM {TABLE} WHERE source_month = '{month}'"
        ).first()[0]
        log.info("Rows of %s in table %s: %d", month, TABLE, month_rows)
        return month_rows
    finally:
        spark.stop()


def analyze():
    """Stage 4: run the daily SQL query on the Iceberg table and log the result."""
    spark = get_spark("taxi-analyze")
    try:
        with open(SQL_FILE) as f:
            query = f.read()
        rows = spark.sql(query).collect()
        log.info("trip_date | trip_count | avg_duration_minutes")
        for r in rows:
            log.info("%s | %d | %.2f", r["trip_date"], r["trip_count"], r["avg_duration_minutes"])
        return len(rows)
    finally:
        spark.stop()
