-- Gold layer schema. This file is a reference, not something you need to run
-- yourself: spark_jobs/silver_to_gold.py applies this exact DDL automatically
-- (see its CREATE_TABLE_SQL and ALTER_TABLE_SQL constants) every time it
-- runs, via `CREATE TABLE IF NOT EXISTS` + `ADD COLUMN IF NOT EXISTS`. Keep
-- this file in sync if you change either.
--
-- Idempotency note: silver_to_gold.py does not rely on this PRIMARY KEY to
-- upsert. It DELETEs the month's rows before every write, then appends --
-- the PK just guards against a bug writing duplicate (trip_date,
-- pickup_zone_id) rows, it isn't load-bearing for correctness.

CREATE TABLE IF NOT EXISTS daily_zone_revenue (
    trip_date       DATE NOT NULL,
    pickup_zone_id  INTEGER NOT NULL,
    trip_count      BIGINT NOT NULL,
    total_revenue   NUMERIC(12, 2) NOT NULL,
    avg_trip_miles  NUMERIC(6, 2) NOT NULL,
    PRIMARY KEY (trip_date, pickup_zone_id)
);

-- pickup_borough/pickup_zone: joined in from reference/taxi_zone_lookup.csv
-- (NYC TLC's zone-id -> borough/zone table) via a broadcast join in
-- silver_to_gold.py. Nullable, not NOT NULL: TLC location IDs 264/265 are
-- "Unknown"/"N/A" placeholders with no match in the lookup table, and the
-- left join deliberately keeps those rows with NULL here instead of
-- dropping them.
ALTER TABLE daily_zone_revenue ADD COLUMN IF NOT EXISTS pickup_borough VARCHAR(64);
ALTER TABLE daily_zone_revenue ADD COLUMN IF NOT EXISTS pickup_zone VARCHAR(64);

-- TODO(learning): once this table feels familiar, design a second gold table
-- yourself -- e.g. daily totals by payment_type, or a vendor-level summary --
-- and add a matching aggregation + JDBC write to silver_to_gold.py.
