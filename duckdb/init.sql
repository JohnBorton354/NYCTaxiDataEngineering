-- Loaded automatically via `duckdb ... -init init.sql` (see docker-compose.yml's
-- duckdb service). Re-run on every shell launch, so nothing here needs to be
-- permanent -- a session-scoped secret is exactly right.

INSTALL httpfs;
LOAD httpfs;

CREATE OR REPLACE SECRET minio_lake (
    TYPE S3,
    KEY_ID 'minioadmin',
    SECRET 'minioadmin',
    ENDPOINT 'minio:9000',
    URL_STYLE 'path',
    USE_SSL false
);

-- hive_partitioning=true reads year=/month= out of the folder names as real
-- columns instead of just opaque paths. Both views below are live the moment
-- ingest_to_bronze / clean_to_silver have run at least once.
CREATE OR REPLACE VIEW bronze_yellow_tripdata AS
    SELECT * FROM read_parquet(
        's3://lake/bronze/yellow_tripdata/**/*.parquet',
        hive_partitioning = true
    );

CREATE OR REPLACE VIEW silver_yellow_tripdata AS
    SELECT * FROM read_parquet(
        's3://lake/silver/yellow_tripdata/**/*.parquet',
        hive_partitioning = true
    );

-- Gold lives in Postgres, not the lake (see silver_to_gold.py), so there's no
-- Parquet to read_parquet() here. Not run automatically -- ATTACH fails loudly
-- if postgres isn't up, and that shouldn't take down the two views above. Run
-- this yourself inside the shell once you want to query gold from here too:
--
--   INSTALL postgres; LOAD postgres;
--   ATTACH 'dbname=warehouse user=airflow password=airflow host=postgres port=5432'
--       AS warehouse (TYPE postgres);
--   SELECT * FROM warehouse.daily_zone_revenue ORDER BY trip_date LIMIT 10;

-- Phase 4 TODO: for the ELT variant, this is your alternative to Postgres --
-- `CREATE TABLE raw_yellow_tripdata AS SELECT * FROM bronze_yellow_tripdata;`
-- loads it in, then transform with plain SQL (or dbt-duckdb) from there.
