"""Stage 1 of 3: download one month of NYC yellow taxi trips and land it in
bronze, as-is.

Bronze = raw, minimally-touched data. The only additions here are lineage
columns (_ingested_at, _source_file); no cleaning or typecasting happens yet
(that's bronze_to_silver.py).

This is also the only stage that reaches outside the lake at all -- see the
README's "Acquiring data" section for why the pipeline doesn't need you to
manually download anything.

Run standalone (outside Airflow) for local testing:
    spark-submit \
        --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
        spark_jobs/ingest_bronze.py --year 2023 --month 01
"""
import argparse
import os
import tempfile
import urllib.request

from pyspark.sql import functions as F

from common import build_spark_session, lake_path

TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"

# Shared bind-mount path: this script runs as the Spark *driver* inside the
# airflow container (client mode), but the actual `spark.read.parquet(...)`
# below is executed by tasks scheduled onto the spark-worker container. Those
# only see files under paths that are mounted into them too -- writing to
# /tmp here would work for the driver but 404 for every executor.
# /opt/spark_data is mounted at this same path in airflow-*, spark-master,
# and spark-worker in docker-compose.yml, so both sides see the same file.
RAW_LANDING_DIR = "/opt/spark_data/raw"


def download_source_file(year: str, month: str) -> str:
    filename = f"yellow_tripdata_{year}-{month}.parquet"
    url = f"{TLC_BASE_URL}/{filename}"
    os.makedirs(RAW_LANDING_DIR, exist_ok=True)
    local_path = os.path.join(RAW_LANDING_DIR, filename)

    print(f"Downloading {url} -> {local_path}")
    # Download to a temp name first, then atomically rename into place.
    # TODO(learning): comment out the tmp-file dance and download straight to
    # `local_path` instead. Kill the task (docker compose restart
    # airflow-scheduler) mid-download, then re-trigger it. With the atomic
    # rename, a half-downloaded file never becomes visible at `local_path`,
    # so Spark never reads a truncated Parquet file. Without it, you can.
    tmp_fd, tmp_path = tempfile.mkstemp(dir=RAW_LANDING_DIR)
    os.close(tmp_fd)
    urllib.request.urlretrieve(url, tmp_path)
    # mkstemp() creates its file mode 0600 (owner-only) regardless of umask,
    # on purpose -- it's designed for secrets, not data meant to be read by
    # someone else. os.replace() is a pure rename, so it carries that 0600
    # forward. That's fine for the driver (this process, in the airflow
    # container) but breaks the executor reading this same path from inside
    # the spark-worker container, which runs as a different uid -- it gets
    # "FileNotFoundException ... (Permission denied)", not "file not found".
    # Widen it before the rename so any uid can read it.
    os.chmod(tmp_path, 0o644)
    os.replace(tmp_path, local_path)  # atomic within the same filesystem
    return local_path


def main(year: str, month: str) -> None:
    local_path = download_source_file(year, month)

    spark = build_spark_session("ingest_bronze")
    df = (
        spark.read.parquet(f"file://{local_path}")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.lit(os.path.basename(local_path)))
    )

    target = lake_path("bronze", year, month)
    print(f"Writing bronze parquet -> {target}")
    # Overwrite (not append) so re-running a past logical date replaces that
    # partition instead of duplicating rows -- this is what makes backfills
    # safe to re-run. TODO(learning): change this to mode("append") and
    # re-trigger the same month twice. Query the result in DuckDB
    # (`SELECT count(*) FROM bronze_yellow_tripdata WHERE month='01'`) and
    # watch the row count double -- that's the failure mode overwrite avoids.
    df.write.mode("overwrite").parquet(target)

    print(f"Rows written: {df.count()}")
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--year", required=True, help="4-digit year, e.g. 2023")
    parser.add_argument("--month", required=True, help="2-digit month, e.g. 01")
    args = parser.parse_args()
    main(args.year, args.month)
