-- The `airflow` database is created automatically by the postgres image
-- (POSTGRES_DB=airflow). This script adds a second database on the same
-- instance to act as the warehouse target for gold tables (Phase 3+).
CREATE DATABASE warehouse;
