"""Shared helpers for the spark_jobs/*.py scripts that Airflow submits.

Pulled out once ingest_bronze.py, bronze_to_silver.py, and silver_to_gold.py
all needed the same S3A-configured SparkSession and the same lake path
convention -- three copies of the same six lines was the signal to stop
copy-pasting, not the first one.

Import note: spark-submit runs these jobs as `python /opt/airflow/spark_jobs/<script>.py`,
and CPython automatically adds a script's own directory to sys.path -- so
`from common import ...` works with no extra configuration. This only holds
for driver-side code, though: nothing in this file is safe to call from
inside a UDF or RDD closure, because executors never import it (it isn't
shipped to them). If you ever need that, you'd add `--py-files common.py`
to the SparkSubmitOperator.
"""
import os

from pyspark.sql import SparkSession


def build_spark_session(app_name: str) -> SparkSession:
    """SparkSession wired up to read/write MinIO over the s3a:// connector.

    TODO(learning): these are all `spark.hadoop.fs.s3a.*` configs, which is
    Hadoop's (not Spark's) S3 connector. Try pointing this at real AWS S3
    instead of MinIO some day -- you'd drop path.style.access and the
    endpoint override, and see virtual-hosted-style addressing kick in
    instead. Same code, different storage backend, is the whole point of
    the lake being "just" object storage.
    """
    endpoint = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
    access_key = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
    secret_key = os.environ.get("MINIO_SECRET_KEY", "minioadmin")

    return (
        SparkSession.builder.appName(app_name)
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def lake_path(zone: str, year: str, month: str, table: str = "yellow_tripdata") -> str:
    """s3a:// path for one medallion zone's partition of one table.

    e.g. lake_path("silver", "2023", "01") ->
         "s3a://lake/silver/yellow_tripdata/year=2023/month=01"

    Every zone uses the same year=/month= partitioning so that a month can be
    reprocessed end to end just by re-running the DAG for that logical date --
    that's what makes mode("overwrite") on this path idempotent instead of
    something that silently accumulates duplicate data across retries.
    """
    bucket = os.environ.get("LAKE_BUCKET", "lake")
    return f"s3a://{bucket}/{zone}/{table}/year={year}/month={month}"
