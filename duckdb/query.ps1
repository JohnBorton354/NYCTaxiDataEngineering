<#
.SYNOPSIS
    Run an ad hoc SQL query against the bronze/silver lake for experimentation.

.DESCRIPTION
    Deliberately NOT part of the Airflow-orchestrated pipeline (dags/,
    spark_jobs/) -- this is a dev tool for poking at what's already landed in
    the lake, nothing here runs on a schedule or feeds downstream tasks.

    Reuses the same on-demand `duckdb` compose service as the interactive
    shell (see README "Exploring the lake with DuckDB"): it loads
    duckdb/init.sql first (S3 secret + the bronze_yellow_tripdata /
    silver_yellow_tripdata views), then runs your query and exits, so you
    don't have to retype that setup for every one-off question.

.PARAMETER Sql
    The SQL query to run. Single-quote it so SQL string literals (which use
    single quotes) don't fight with PowerShell's own quoting.

.EXAMPLE
    .\duckdb\query.ps1 'SELECT count(*) FROM bronze_yellow_tripdata'

.EXAMPLE
    .\duckdb\query.ps1 'SELECT month, count(*) trips, round(avg(trip_distance), 2) avg_miles FROM silver_yellow_tripdata GROUP BY month ORDER BY month'

.EXAMPLE
    .\duckdb\query.ps1 'SELECT * FROM bronze_yellow_tripdata WHERE trip_distance > 50 LIMIT 20'
#>
param(
    [Parameter(Mandatory = $true, Position = 0)]
    [string]$Sql
)

docker compose run --rm duckdb duckdb /workspace/warehouse.duckdb -init /workspace/init.sql -box -c $Sql
