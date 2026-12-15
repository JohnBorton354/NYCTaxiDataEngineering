"""NYC yellow taxi trips: bronze -> silver -> gold, as four chained tasks.

    wait_for_source_file -- HttpSensor                    (poll TLC until the file exists)
    ingest_to_bronze      -- spark_jobs/ingest_bronze.py    (download from TLC, land as-is)
    clean_to_silver       -- spark_jobs/bronze_to_silver.py (typecast, filter, dedupe)
    aggregate_to_gold     -- spark_jobs/silver_to_gold.py   (aggregate, load to Postgres)

Each Spark stage is a separate SparkSubmitOperator (a separate spark-submit,
a separate Spark application) rather than one big script -- that's what
makes them independently retriable: if aggregate_to_gold fails, Airflow
retries just that task, re-reading silver from MinIO, without
re-downloading or re-cleaning anything.

All four are parameterized by the DAG run's logical date
(`data_interval_start`), not "today" -- that's what makes a manual run for a
past month and a backfill behave identically. See the README's "Acquiring
data" section for how to actually trigger this for a specific month.

TODO(learning), roughly in order of how much they change the DAG's shape:
  - Add a data-quality task between clean_to_silver and aggregate_to_gold
    that fails (and blocks aggregate_to_gold) if e.g. silver's row count is
    zero, or fare_amount has nulls. Right now nothing stops bad silver
    output from reaching gold.
  - Flip catchup=True and backfill a range of historical months:
        airflow dags backfill taxi_pipeline -s 2023-01-01 -e 2023-06-01
    then run the exact same backfill a second time. Every row count in gold
    should come out identical, not doubled -- if it doesn't, idempotency
    broke somewhere in the chain.
  - Build the ELT variant alongside this one (see README Phase 4): same
    source data, but load raw and transform with SQL (dbt-duckdb or
    Postgres) instead of Spark.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.http.sensors.http import HttpSensor

# hadoop-aws + aws-java-sdk-bundle give Spark the s3a:// connector it needs to
# talk to MinIO. Resolved via Maven at submit time (cached in the ivy_cache
# volume after the first run).
S3A_PACKAGES = "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262"
# Only aggregate_to_gold talks to Postgres, so only it needs the JDBC driver
# on top of the S3A packages every task needs.
POSTGRES_JDBC_PACKAGE = "org.postgresql:postgresql:42.7.3"

# Reused by all three tasks: {{ data_interval_start }} is the DAG run's
# logical date (e.g. a @monthly run for January renders as year=2023,
# month=01), not wall-clock "today". That's what a backfill re-derives per
# historical run, and what makes each task's spark_jobs/*.py --year/--month
# arguments correct regardless of when the task actually executes.
DATE_ARGS = [
    "--year", "{{ data_interval_start.strftime('%Y') }}",
    "--month", "{{ data_interval_start.strftime('%m') }}",
]

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="taxi_pipeline",
    description="NYC yellow taxi trips: bronze -> silver -> gold medallion pipeline",
    default_args=default_args,
    start_date=datetime(2023, 1, 1),
    schedule="@monthly",
    # False = only run for logical dates from "now" going forward once
    # unpaused, not every month back to start_date. TODO(learning): see the
    # backfill TODO above for how to deliberately run past dates instead.
    catchup=False,
    max_active_runs=1,
    tags=["bronze", "silver", "gold"],
) as dag:
    wait_for_source_file = HttpSensor(
        task_id="wait_for_source_file",
        http_conn_id="tlc_cloudfront",
        endpoint="trip-data/yellow_tripdata_{{ data_interval_start.strftime('%Y-%m') }}.parquet",
        method="HEAD",
        # TLC returns 403 Forbidden for a file that hasn't been published
        # yet, not 404 -- confirmed by hand against the real endpoint.
        # HttpSensor's default allowlist is only ("404",), so without adding
        # "403" here this would hard-fail the task on an unpublished month
        # instead of doing what a sensor is for: waiting and checking again.
        response_error_codes_allowlist=["404", "403"],
        mode="reschedule",  # release the worker slot between checks instead of blocking it
        poke_interval=60 * 60 * 6,  # check every 6 hours
        timeout=60 * 60 * 24 * 10,  # give up after 10 days
        # TODO(learning): to actually watch the reschedule behavior happen
        # instead of waiting hours for real, temporarily point `endpoint` at
        # a month you know is unpublished and drop poke_interval to ~30 --
        # you'll see the task cycle through "up_for_reschedule" in the UI.
    )

    ingest_to_bronze = SparkSubmitOperator(
        task_id="ingest_to_bronze",
        application="/opt/airflow/spark_jobs/ingest_bronze.py",
        conn_id="spark_default",
        packages=S3A_PACKAGES,
        application_args=DATE_ARGS,
    )

    clean_to_silver = SparkSubmitOperator(
        task_id="clean_to_silver",
        application="/opt/airflow/spark_jobs/bronze_to_silver.py",
        conn_id="spark_default",
        packages=S3A_PACKAGES,
        application_args=DATE_ARGS,
    )

    aggregate_to_gold = SparkSubmitOperator(
        task_id="aggregate_to_gold",
        application="/opt/airflow/spark_jobs/silver_to_gold.py",
        conn_id="spark_default",
        packages=f"{S3A_PACKAGES},{POSTGRES_JDBC_PACKAGE}",
        application_args=DATE_ARGS,
    )

    wait_for_source_file >> ingest_to_bronze >> clean_to_silver >> aggregate_to_gold
