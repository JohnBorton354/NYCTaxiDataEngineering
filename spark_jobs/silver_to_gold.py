"""Stage 3 of 3: aggregate silver trip data into a gold summary table and
load it into the `warehouse` Postgres database.

Basic version: one gold table (daily_zone_revenue), full delete-then-reinsert
of the month being processed. See sql/create_gold_tables.sql for the schema
this writes into (kept in sync with CREATE_TABLE_SQL below), and the TODOs
for where to take this further.

Run standalone for local testing (needs the Postgres JDBC driver too):
    spark-submit \
        --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,org.postgresql:postgresql:42.7.3 \
        spark_jobs/silver_to_gold.py --year 2023 --month 01
"""
import argparse
import calendar
import os

import psycopg2
from pyspark.sql import functions as F

from common import build_spark_session, lake_path

GOLD_TABLE = "daily_zone_revenue"

# NYC TLC's zone-id -> borough/zone reference table: ~265 rows, effectively
# static (it's committed at reference/taxi_zone_lookup.csv, not downloaded at
# run time -- unlike ingest_bronze.py's trip data, this doesn't change month
# to month, so there's no reason to hit the network for it on every run).
# Mounted into every container that needs to read it -- see docker-compose.yml.
ZONE_LOOKUP_PATH = "/opt/reference/taxi_zone_lookup.csv"

CREATE_TABLE_SQL = f"""
CREATE TABLE IF NOT EXISTS {GOLD_TABLE} (
    trip_date       DATE NOT NULL,
    pickup_zone_id  INTEGER NOT NULL,
    trip_count      BIGINT NOT NULL,
    total_revenue   NUMERIC(12, 2) NOT NULL,
    avg_trip_miles  NUMERIC(6, 2) NOT NULL,
    PRIMARY KEY (trip_date, pickup_zone_id)
);
"""

# Separate ALTER statements, not just a wider CREATE_TABLE_SQL: if this table
# already exists from a previous run (it does, once you've run this once),
# `CREATE TABLE IF NOT EXISTS` is a no-op and would never add these columns.
# `ADD COLUMN IF NOT EXISTS` makes picking up a schema change idempotent for
# both a brand-new database and one that already has months of data in it.
# Nullable, not NOT NULL: a handful of real TLC location IDs (264, 265) are
# "Unknown"/"N/A" placeholders with no match in the lookup table, and the
# left join below leaves those as NULL on purpose rather than dropping the row.
ALTER_TABLE_SQL = [
    f"ALTER TABLE {GOLD_TABLE} ADD COLUMN IF NOT EXISTS pickup_borough VARCHAR(64);",
    f"ALTER TABLE {GOLD_TABLE} ADD COLUMN IF NOT EXISTS pickup_zone VARCHAR(64);",
]


def warehouse_connection_params() -> dict:
    # Reuses the same airflow/airflow role that owns the metadata DB, since
    # it's the same Postgres instance and this is a learning project.
    # TODO(learning): create a separate Postgres role scoped to only the
    # `warehouse` database and swap these credentials -- this is the kind of
    # least-privilege separation a real warehouse target would have.
    return dict(
        host=os.environ.get("WAREHOUSE_DB_HOST", "postgres"),
        port=os.environ.get("WAREHOUSE_DB_PORT", "5432"),
        dbname=os.environ.get("WAREHOUSE_DB_NAME", "warehouse"),
        user=os.environ.get("WAREHOUSE_DB_USER", "airflow"),
        password=os.environ.get("WAREHOUSE_DB_PASSWORD", "airflow"),
    )


def ensure_table_and_clear_month(year: str, month: str) -> None:
    """Make sure the gold table exists, then delete this month's rows.

    This is Postgres's equivalent of ingest_bronze.py's
    write.mode("overwrite") on a Parquet partition: without it, re-running
    aggregate_to_gold for the same month would append a second copy of every
    row instead of replacing them, because JDBC append mode has no concept
    of "this partition" the way a Parquet path does.

    Plain psycopg2 here, not Spark -- this is small, row-oriented,
    transactional work (a DDL statement and a scoped DELETE), which is
    exactly what a distributed engine is *not* built for. Reach for the
    right-sized tool, not the one already in your hand.
    """
    first_day = f"{year}-{month}-01"
    days_in_month = calendar.monthrange(int(year), int(month))[1]
    last_day = f"{year}-{month}-{days_in_month:02d}"

    conn = psycopg2.connect(**warehouse_connection_params())
    try:
        with conn, conn.cursor() as cur:
            cur.execute(CREATE_TABLE_SQL)
            for stmt in ALTER_TABLE_SQL:
                cur.execute(stmt)
            cur.execute(
                f"DELETE FROM {GOLD_TABLE} WHERE trip_date BETWEEN %s AND %s",
                (first_day, last_day),
            )
            print(f"Cleared {cur.rowcount} existing {GOLD_TABLE} row(s) for {year}-{month}")
    finally:
        conn.close()


def main(year: str, month: str) -> None:
    ensure_table_and_clear_month(year, month)

    spark = build_spark_session("silver_to_gold")
    silver = spark.read.parquet(lake_path("silver", year, month))

    zone_lookup = (
        spark.read.option("header", True).csv(f"file://{ZONE_LOOKUP_PATH}")
        .select(
            F.col("LocationID").cast("int").alias("zone_id"),
            F.col("Borough").alias("pickup_borough"),
            F.col("Zone").alias("pickup_zone"),
        )
    )

    # TODO(learning): this is a single groupBy on one column (pickup zone).
    # Once it's familiar, design a second gold table yourself -- e.g. daily
    # totals by payment_type, or a rolling 7-day revenue average per zone
    # using Window.partitionBy(...).orderBy(...).rowsBetween(...) instead of
    # a plain groupBy. Add the DDL to sql/create_gold_tables.sql and a
    # matching aggregation + JDBC write here.
    gold = (
        silver
        .withColumn("trip_date", F.to_date("pickup_datetime"))
        .groupBy("trip_date", F.col("pu_location_id").alias("pickup_zone_id"))
        .agg(
            F.count(F.lit(1)).alias("trip_count"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("trip_distance"), 2).alias("avg_trip_miles"),
        )
        # Broadcast join, deliberately: zone_lookup is ~265 rows, small enough
        # to ship whole to every executor, so Spark skips shuffling the larger
        # (aggregated, but still per-zone-per-day) gold side across the
        # network to align matching keys -- the standard join strategy when
        # one side is a small dimension table and the other isn't. Compare the
        # Spark UI's SQL tab with and without F.broadcast(): look for
        # "BroadcastHashJoin" vs "SortMergeJoin" in the query plan.
        # left, not inner: a few real TLC location IDs (264, 265) are
        # "Unknown"/"N/A" placeholders with no match here -- left join keeps
        # those gold rows with NULL borough/zone instead of silently dropping them.
        .join(F.broadcast(zone_lookup), on=F.col("pickup_zone_id") == F.col("zone_id"), how="left")
        .select(
            "trip_date", "pickup_zone_id", "pickup_borough", "pickup_zone",
            "trip_count", "total_revenue", "avg_trip_miles",
        )
    )

    params = warehouse_connection_params()
    jdbc_url = f"jdbc:postgresql://{params['host']}:{params['port']}/{params['dbname']}"

    print(f"Writing {GOLD_TABLE} -> {jdbc_url}")
    # append, not overwrite: Spark's JDBC overwrite mode would DROP and
    # recreate the whole table (every month, not just this one). The DELETE
    # in ensure_table_and_clear_month() already scoped this to one month, so
    # append here is the correct, idempotent half of that pair.
    # TODO(learning): change this to mode("overwrite") once, rerun the DAG
    # for a single month, then check the table -- every other month's data
    # is gone. That's the mistake this comment is warning you away from.
    (
        gold.write
        .mode("append")
        .jdbc(
            url=jdbc_url,
            table=GOLD_TABLE,
            properties={
                "user": params["user"],
                "password": params["password"],
                "driver": "org.postgresql.Driver",
            },
        )
    )
    print(f"Rows written: {gold.count()}")

    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--year", required=True)
    parser.add_argument("--month", required=True)
    args = parser.parse_args()
    main(args.year, args.month)
