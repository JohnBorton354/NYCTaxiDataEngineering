"""Stage 2 of 3: clean, typecast, and dedupe bronze trip data into silver.

Deliberately basic: a fixed column list, a handful of sanity filters, and one
dedupe key. It's enough to see the bronze -> silver shape end to end. The
TODOs below are where to push on it once this feels obvious.

Run standalone for local testing:
    spark-submit \
        --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
        spark_jobs/bronze_to_silver.py --year 2023 --month 01
"""
import argparse

from pyspark.sql import functions as F

from common import build_spark_session, lake_path


def main(year: str, month: str) -> None:
    spark = build_spark_session("bronze_to_silver")
    bronze = spark.read.parquet(lake_path("bronze", year, month))

    silver = (
        bronze
        # 1. Select + typecast. TLC's raw column names/casing drift across
        #    years (e.g. "Airport_fee" appears, disappears, and is renamed
        #    over the years) -- naming things explicitly here means every
        #    downstream job only ever has to know about *this* schema, not
        #    whatever the source happened to publish for a given month.
        #    TODO(learning): print(bronze.schema) for a few different years
        #    (try 2019 vs 2023) and see which raw columns actually differ.
        .select(
            F.col("VendorID").cast("int").alias("vendor_id"),
            F.col("tpep_pickup_datetime").cast("timestamp").alias("pickup_datetime"),
            F.col("tpep_dropoff_datetime").cast("timestamp").alias("dropoff_datetime"),
            F.col("passenger_count").cast("int").alias("passenger_count"),
            F.col("trip_distance").cast("double").alias("trip_distance"),
            F.col("PULocationID").cast("int").alias("pu_location_id"),
            F.col("DOLocationID").cast("int").alias("do_location_id"),
            F.col("payment_type").cast("int").alias("payment_type"),
            F.col("fare_amount").cast("double").alias("fare_amount"),
            F.col("tip_amount").cast("double").alias("tip_amount"),
            F.col("tolls_amount").cast("double").alias("tolls_amount"),
            F.col("total_amount").cast("double").alias("total_amount"),
        )
        # 2. Throw out rows that are physically impossible, not just
        #    inconvenient -- every one of these is a real pattern in TLC
        #    data, not a hypothetical edge case.
        #    TODO(learning): before adding a filter, run
        #    bronze.filter(<condition>).count() to see how many rows it
        #    actually removes. Some of these barely fire; knowing which
        #    ones matters is part of the exercise.
        .filter(F.col("passenger_count") > 0)
        .filter(F.col("trip_distance") > 0)
        # Upper bound, not just a floor: raw TLC data has occasional rows
        # with trip_distance in the thousands or tens of thousands of miles
        # (bad GPS reads / data entry, not real trips -- nothing in the NYC
        # metro area is anywhere close). Left unfiltered, one such row can
        # dominate a downstream average badly enough to overflow a
        # NUMERIC(6,2) gold column when it's the only trip in its group.
        # 100 miles is a generous, well-documented sanity bound for this
        # dataset, not a tight one -- real trips essentially never approach it.
        .filter(F.col("trip_distance") <= 100)
        .filter(F.col("fare_amount") >= 0)
        .filter(F.col("total_amount") >= 0)
        .filter(F.col("dropoff_datetime") > F.col("pickup_datetime"))
        # TLC source files sometimes contain a handful of rows timestamped
        # in the adjacent month (clock drift / late writes near month
        # boundaries). Bronze is "as-is" so those rows land there anyway;
        # silver is where we enforce that a month's partition only contains
        # that month's trips.
        .filter(F.year("pickup_datetime") == F.lit(int(year)))
        .filter(F.month("pickup_datetime") == F.lit(int(month)))
        # 3. Dedupe on a natural key. Two rows sharing vendor + pickup/
        #    dropoff time + both location IDs are almost certainly the same
        #    trip ingested twice, not two different trips.
        #    TODO(learning): this key is a guess, not a documented TLC
        #    guarantee. Try `bronze.groupBy(<key columns>).count().filter("count > 1")`
        #    and look at what you actually find before trusting it.
        .dropDuplicates([
            "vendor_id", "pickup_datetime", "dropoff_datetime",
            "pu_location_id", "do_location_id",
        ])
        .withColumn("_processed_at", F.current_timestamp())
    )

    # TODO(learning): add `silver = silver.cache()` here, then compare the
    # Spark UI (localhost:8080 -> running application -> SQL/Storage tabs)
    # between the count() below and the write() that follows. Without
    # caching, each action re-reads and re-filters bronze from scratch --
    # at this data volume it may barely matter, but it's the exact pattern
    # that does matter once a DAG has multiple actions on the same DataFrame.

    target = lake_path("silver", year, month)
    print(f"Writing silver parquet -> {target}")
    silver.write.mode("overwrite").parquet(target)  # see ingest_bronze.py for why overwrite, not append
    print(f"Rows written: {silver.count()}")

    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--year", required=True)
    parser.add_argument("--month", required=True)
    args = parser.parse_args()
    main(args.year, args.month)
