# NYC Taxi Data Engineering

A hands-on ETL/ELT project for learning Spark + Airflow, built around NYC TLC
yellow taxi trip data. The dataset is real, messy, and large enough (hundreds
of MB per month, in Parquet) that partitioning and transformation choices
actually matter.

The pipeline follows the **medallion architecture**:

```
NYC TLC (public Parquet files)
        │  wait_for_source_file: poll until the month's file is published
        ▼
        │  ingest_to_bronze:    download, tag with lineage columns
        ▼
   bronze  (raw, as-is)
        │  clean_to_silver:     typecast, filter bad rows, dedupe
        ▼
   silver  (clean, typed, deduped)
        │  aggregate_to_gold:   groupBy + aggregate
        ▼
   gold    (business metrics)
        │  load (delete-then-insert, scoped to the month)
        ▼
   Postgres `warehouse` database
```

All four stages are real, working tasks orchestrated by one Airflow DAG --
see "How the pipeline works" below. They're intentionally *basic*: one
cleaning pass, one aggregation, no data-quality gate yet. That's next (see
"Roadmap").

Object storage (bronze/silver/gold) lives in **MinIO**, an S3-compatible store
you run locally -- so everything you learn about `s3a://` paths, partitioned
writes, and overwrite semantics transfers directly to real S3 later.

## Status

This repo is set up as a **guided build**, not a finished pipeline. The core
wait -> bronze -> silver -> gold flow is real and working end to end: trigger
the DAG and data actually moves from NYC TLC, through MinIO, into Postgres.
What's still basic on purpose, left for you to harden:

- no data-quality gate between silver and gold
- `catchup` is off, so you haven't exercised a real backfill yet
- only one gold table, only the ETL direction (no ELT/dbt variant yet)

See "Roadmap" for all of these as concrete, ordered exercises.

## Stack

| Component | Role |
|---|---|
| Docker + Docker Compose | Runs everything, avoids local dependency hell |
| Airflow 2.9 (LocalExecutor) | Orchestration: DAGs, scheduling, retries |
| Spark 3.5 (standalone cluster: 1 master + 1 worker) | Distributed transforms |
| Postgres 16 | Airflow metadata (`airflow` db) + warehouse target (`warehouse` db) |
| MinIO | S3-compatible object store for the bronze/silver/gold lake |
| DuckDB | Secondary, on-demand target: queries the lake's Parquet directly, no server/loading step |

Airflow submits jobs to the Spark cluster via `SparkSubmitOperator` in client
mode: the driver runs inside the Airflow container (using `pyspark`'s bundled
`spark-submit`), and executors run on the `spark-worker` container. This is
closer to how a real deployment is wired than running PySpark in-process
inside a `PythonOperator`, and it's what makes the Spark UI (shuffles,
stages, executors) something you can actually look at.

## Local-only access

Every published port in `docker-compose.yml` is bound explicitly to
`127.0.0.1` (e.g. `"127.0.0.1:8090:8080"`), not left as bare
`"8090:8080"` -- Docker binds that form to `0.0.0.0`, every network
interface, by default. With the explicit loopback binding, nothing in this
stack is reachable from your LAN or the internet, regardless of Windows
Firewall or network profile settings. If you ever add a new published port,
give it the same `127.0.0.1:` prefix or it's reachable from your network by
default. Credentials throughout are weak, shared defaults on purpose
(`admin`/`admin`, `minioadmin`/`minioadmin`, `airflow`/`airflow`) -- fine for
loopback-only, not fine for anything exposed further.

That's about *inbound* access -- a separate question from *outbound*. The
pipeline does reach out to the public internet on its own: Docker image
pulls, Spark's Ivy dependency resolution (Maven Central, cached after the
first run), and `ingest_to_bronze` downloading each month's file from NYC
TLC's public bucket. None of that creates any inbound exposure back in.

## Prerequisites

- Docker Desktop, with **at least 8 GB RAM** allocated (Settings > Resources).
  This stack runs 8 containers; go to 10-12 GB if your machine can spare it.
- Internet access on first run: Spark resolves the `hadoop-aws` /
  `aws-java-sdk-bundle` jars via Maven the first time a job runs (cached
  afterwards in the `ivy_cache/` directory), and `ingest_bronze.py` downloads
  the source Parquet file from NYC TLC's public CloudFront bucket.

## Quickstart

```powershell
Copy-Item .env.example .env
docker compose build
docker compose up -d
```

First boot takes a few minutes (image builds + `airflow db migrate`). Once
it's up:

- Airflow UI: http://localhost:8090 (admin / admin)
- Spark master UI: http://localhost:8080
- Spark worker UI: http://localhost:8081
- MinIO console: http://localhost:9001 (minioadmin / minioadmin)
- Postgres: `localhost:5432`, user `airflow` / password `airflow`, databases
  `airflow` and `warehouse`

In the Airflow UI, unpause `taxi_pipeline` and trigger it manually (or just
wait for the schedule). You'll see three tasks run in sequence:
`ingest_to_bronze` -> `clean_to_silver` -> `aggregate_to_gold`. Watch the
task logs -- each one prints what it downloaded/read, how many rows it
filtered or aggregated, and where it wrote. When it's done:

- MinIO console: `lake/bronze/yellow_tripdata/...` and
  `lake/silver/yellow_tripdata/...` should both have Parquet files.
- Postgres `warehouse` database: `SELECT * FROM daily_zone_revenue;` should
  have rows (connect with any Postgres client at `localhost:5432`, or
  `docker compose exec postgres psql -U airflow -d warehouse`).

To tear down: `docker compose down` (add `-v` to also wipe Postgres/MinIO
volumes and start completely fresh).

## Acquiring data

You don't manually download anything -- that's `ingest_to_bronze`'s job.
[spark_jobs/ingest_bronze.py](spark_jobs/ingest_bronze.py) downloads
`yellow_tripdata_{year}-{month}.parquet` directly from NYC TLC's public
CloudFront bucket (`https://d37ci6vzurychx.cloudfront.net/trip-data/...`) --
no API key, no account, it's a public dataset. *Which* month it fetches
comes entirely from the DAG run's **logical date**, not wall-clock time, so
"acquiring data" really means "triggering the DAG for the month you want":

- **Let it run on schedule**: `taxi_pipeline` is `@monthly` with
  `catchup=False`, so once unpaused it'll pick up new months going forward
  on its own. `wait_for_source_file` means this is now safe to leave
  unattended even if TLC hasn't published yet -- it waits instead of failing.
- **Trigger one specific past month**, from the Airflow UI (Trigger DAG,
  then edit the logical date) or the CLI -- note the flag is `--exec-date`
  here (Airflow 2.x), not `--logical-date` (that's the Airflow 3.x name):
  ```powershell
  docker compose exec airflow-scheduler airflow dags trigger taxi_pipeline --exec-date 2023-06-01T00:00:00+00:00
  ```
- **Backfill a range of months at once** -- the real tool for "get me a
  year of data to practice with," or everything available at once:
  ```powershell
  docker compose exec airflow-scheduler airflow dags backfill taxi_pipeline -s 2023-01-01 -e 2023-06-01 -y
  ```
  (`-y` skips the confirmation prompt, needed since this runs non-interactively.
  Add `--reset-dagruns` instead if you want to force-redo months that already succeeded.)

Two things to know about the source itself:
- **Lag**: TLC publishes each month's file some months after the fact --
  measured by hand against the real endpoint while building this, the lag
  was closer to 4 months than the commonly-cited 1-2, and it also returns
  **403 Forbidden** for an unpublished file, not 404. `wait_for_source_file`
  handles this for you now; if you ever query the CloudFront URL directly,
  don't assume 404 means "not found."
- **History**: yellow taxi data goes back to 2009, so there's a lot to
  backfill once the pipeline is idempotent enough that you trust re-running it
  (the DAG's `start_date` currently caps this at 2023-01 -- push it back
  yourself if you want to pull in more history).

## How the pipeline works

[dags/taxi_pipeline_dag.py](dags/taxi_pipeline_dag.py) chains a sensor and
three `SparkSubmitOperator` tasks, each a separate `spark-submit` / separate
Spark application, all parameterized by the same DAG logical date:

### 1. `wait_for_source_file` -- `HttpSensor`

Polls the TLC URL for the month being processed with a `HEAD` request until
it returns 200, instead of assuming the file is already published.
`mode="reschedule"` releases the worker slot between checks rather than
blocking it for however long the wait turns out to be. The one non-obvious
part: TLC returns **403 Forbidden** for an unpublished file, not 404 --
confirmed by hand against the real endpoint -- so
`response_error_codes_allowlist` explicitly includes both. `HttpSensor`'s
default only covers 404; without adding 403, this would hard-fail the task
on every unpublished month instead of doing what a sensor is for.

The connection (`tlc_cloudfront`, set via `AIRFLOW_CONN_TLC_CLOUDFRONT` in
`docker-compose.yml`) is in Airflow's JSON format for the same reason as
`spark_default`: `HttpHook` only uses `https://` if `host` already contains
a scheme, or if the connection's `schema` field (not `conn_type`) is
explicitly set to `https` -- a plain `https://host` URI-format value parses
into `conn_type="https"` (which the hook never looks at) and a bare `host`
with no scheme, silently downgrading to plain `http://`.

### 2. `ingest_to_bronze` -- [spark_jobs/ingest_bronze.py](spark_jobs/ingest_bronze.py)

Downloads the month's file from NYC TLC, reads it with Spark, tags it with
`_ingested_at` / `_source_file`, and writes it to
`s3a://lake/bronze/yellow_tripdata/year=YYYY/month=MM/` with
`mode("overwrite")`. No cleaning -- bronze is raw, as-is.

**The gotcha worth understanding**: the download happens in the driver
process (which runs inside the Airflow container, since we're in client
mode), but the actual `spark.read.parquet(...)` is executed by tasks
scheduled onto the Spark worker. If the downloaded file only existed inside
the Airflow container's filesystem, the worker would throw
`FileNotFoundException` trying to read it. That's why `docker-compose.yml`
bind-mounts `./spark_data` at the identical path (`/opt/spark_data`) in the
Airflow containers *and* both Spark containers -- same host directory,
visible everywhere. This distinction (what the driver can see vs. what
executors can see) is one of the more common real-world Spark-on-a-cluster
bugs, and it's worth hitting once locally before it costs you a debugging
session in production.

### 3. `clean_to_silver` -- [spark_jobs/bronze_to_silver.py](spark_jobs/bronze_to_silver.py)

Reads that month's bronze partition, selects and typecasts a fixed set of
columns to consistent names/types, drops rows that are physically impossible
(negative fares, zero passengers, dropoff before pickup, trips whose
pickup timestamp doesn't actually fall in the month being processed), dedupes
on a natural key, and writes to
`s3a://lake/silver/yellow_tripdata/year=YYYY/month=MM/`, again with
`mode("overwrite")`.

### 4. `aggregate_to_gold` -- [spark_jobs/silver_to_gold.py](spark_jobs/silver_to_gold.py)

Reads that month's silver partition, aggregates it into one gold table,
`daily_zone_revenue` (trip count / total revenue / avg trip distance, by
day and pickup zone -- see [sql/create_gold_tables.sql](sql/create_gold_tables.sql)),
and loads it into the Postgres `warehouse` database.

The aggregation also **broadcast-joins** in `pickup_borough`/`pickup_zone`
from [reference/taxi_zone_lookup.csv](reference/taxi_zone_lookup.csv) -- NYC
TLC's zone-id-to-name table, committed to the repo rather than downloaded
(it's static, no reason to hit the network for it every run). At ~265 rows
it's small enough for Spark to ship whole to every executor instead of
shuffling the larger gold side across the network to align join keys --
check the Spark UI's SQL tab for `BroadcastHashJoin` in the query plan to see
this happening.

**The idempotency gotcha here is different from bronze/silver's**: Parquet's
`mode("overwrite")` on a `year=/month=` path is a clean partition swap, but a
JDBC table has no equivalent "overwrite just this path" concept --
`mode("overwrite")` on a JDBC sink drops and recreates the *entire* table.
Instead, the job uses `psycopg2` (a plain Postgres client, not Spark) to run
`DELETE FROM daily_zone_revenue WHERE trip_date BETWEEN ...` scoped to the
month, *then* has Spark `mode("append")` the freshly aggregated rows. That
small, transactional delete-and-recreate-the-schema-if-needed step is
deliberately done outside Spark: it's exactly the kind of row-oriented work a
distributed engine is the wrong tool for.

**Idempotency, all the way through**: every stage above can be re-run for
the same month and produce the same result instead of duplicating data --
bronze/silver via Parquet overwrite, gold via delete-then-insert. This is
what makes the backfill in "Acquiring data" (and any retry Airflow does on
task failure) safe.

## Exploring the lake with DuckDB

Everything above uses Spark because a distributed engine is the point when
you're learning it. But once data exists as Parquet in the lake, you don't
need a cluster to query it -- that's what DuckDB is for here: an in-process
SQL engine, no server, with one of the best Parquet readers around. It's a
good way to build real intuition for the *format* itself (columnar layout,
per-file statistics, partition/predicate pushdown) separately from Spark's
distributed-execution concerns.

It's wired up as an on-demand service, not part of the default stack:

```powershell
docker compose up -d          # make sure minio (and bronze data) exist first
docker compose run --rm duckdb
```

That drops you into an interactive DuckDB shell already configured (via
[duckdb/init.sql](duckdb/init.sql)) with the `httpfs` extension, an S3 secret
pointed at MinIO, and two views -- `bronze_yellow_tripdata` and
`silver_yellow_tripdata` -- over whatever the pipeline has landed so far.
(Gold lives in Postgres, not the lake; `init.sql` has a ready-to-paste
`ATTACH` snippet for querying it from here too.) Things worth trying
immediately:

```sql
-- Row and column shape, no separate "load" step -- straight off Parquet in MinIO
DESCRIBE bronze_yellow_tripdata;
SELECT count(*) FROM bronze_yellow_tripdata;

-- hive_partitioning=true means year/month are real columns, not just paths
SELECT month, count(*) FROM bronze_yellow_tripdata GROUP BY month;

-- Prove partition pruning: EXPLAIN should show only the matching month's
-- files being scanned, not the whole dataset
EXPLAIN SELECT * FROM bronze_yellow_tripdata WHERE year = '2023' AND month = '01';

-- Look at the Parquet file's own metadata: row groups, compression, stats
SELECT * FROM parquet_metadata('s3://lake/bronze/yellow_tripdata/year=2023/month=01/*.parquet');
```

The database file itself (`duckdb/warehouse.duckdb`) persists in the mounted
`duckdb/` folder across shell sessions -- so `CREATE TABLE ... AS SELECT ...`
against the view actually materializes and sticks around, unlike a plain
view which re-reads from MinIO every time.

**For a single one-off query** instead of a full interactive session, use
[duckdb/query.ps1](duckdb/query.ps1) -- same setup (S3 secret, both views),
but it runs one query non-interactively and exits:

```powershell
.\duckdb\query.ps1 'SELECT month, count(*) trips FROM silver_yellow_tripdata GROUP BY month ORDER BY month'
```

This is purely a dev/experimentation tool -- it isn't invoked by the DAG or
any spark_jobs/ script, and nothing about the pipeline depends on it.

This is also where Phase 4 (below) will land: DuckDB is a legitimate ELT
warehouse target, not just a query tool, and pairs naturally with dbt via the
`dbt-duckdb` adapter.

## Roadmap (build these yourself)

### Harden the basic pipeline

- [ ] Flip `catchup=True` and backfill several historical months (command in
      "Acquiring data" above). Then run the *exact same backfill a second
      time*. Every row count -- bronze, silver, and `daily_zone_revenue` --
      should come out identical, not doubled. If it doesn't, idempotency
      broke somewhere in the chain; go find where.
- [ ] Design a second gold table yourself (see the TODO in
      [sql/create_gold_tables.sql](sql/create_gold_tables.sql) and
      [spark_jobs/silver_to_gold.py](spark_jobs/silver_to_gold.py)) --
      something that needs a window function, not just `groupBy`, e.g. a
      rolling 7-day revenue average per zone.

### Phase 4 -- do it again as ELT, compare

Once ETL (transform-in-Spark, load-finished-tables) works end to end, build
the ELT variant to feel the difference directly. Pick a warehouse target:

- **DuckDB** (recommended for this exercise): already wired up (see
  "Exploring the lake with DuckDB" above), zero extra infra, and its
  `dbt-duckdb` adapter is a well-worn combination for exactly this pattern.
- **Postgres**: the `warehouse` database already exists too, if you'd rather
  practice against a real client-server database and its own SQL dialect.

Checklist:

- [ ] Load *raw* bronze data straight into the warehouse instead of
      transforming it in Spark first (`CREATE TABLE ... AS SELECT * FROM
      bronze_yellow_tripdata` if you went with DuckDB; a JDBC/COPY load if
      you went with Postgres).
- [ ] Add [dbt](https://docs.getdbt.com/) and reimplement the silver and gold
      transformations as SQL models running inside the warehouse.
- [ ] Compare: where did the transformation logic move? What got easier
      (SQL, version-controlled models, `dbt test`)? What got harder (no more
      Spark UI for diagnosing a slow join; transformation cost now sits on
      the warehouse instead of a scalable compute layer)?

### Phase 5 -- data quality gate

- [ ] Add a data-quality task that runs after `clean_to_silver` and **blocks**
      `aggregate_to_gold` if it fails (row count above zero, no nulls in key
      columns, fare/distance within sane bounds, etc.).
- [ ] Either use [Great Expectations](https://greatexpectations.io/) or write
      plain `assert`s in a `PythonOperator` -- the point is the DAG dependency
      structure (a real gate, not a check that only logs a warning), not the
      specific tool.

## Concepts to make sure you actually exercise

**Spark**: DataFrame API, `repartition` vs `coalesce`, broadcast joins,
caching, Parquet read/write, schema evolution, using the Spark UI (port 8080)
to diagnose a shuffle-heavy stage.

**Airflow**: DAG structure and task dependencies, operators vs. the TaskFlow
API, XComs, scheduling and `data_interval_start`/`data_interval_end`,
backfills, retries, connections (two now: `spark_default` and
`tlc_cloudfront`, both injected via `AIRFLOW_CONN_*` env vars), and sensors
(`wait_for_source_file` -- specifically `mode="reschedule"` vs the default
`"poke"`, and why blocking a worker slot for hours would be the wrong
choice). The throughline across all of it: **a backfill for a past date
should produce identical output to the original run.** If it doesn't, something isn't
idempotent.

## Learning resources

- *Spark: The Definitive Guide* (Chambers & Zaharia), and the
  [official PySpark docs](https://spark.apache.org/docs/latest/api/python/).
- [Airflow's own tutorial](https://airflow.apache.org/docs/apache-airflow/stable/tutorial/index.html)
  and the [Astronomer guides](https://www.astronomer.io/guides/) (free, well-regarded).

## Troubleshooting

- **Services won't start / OOM**: lower `SPARK_WORKER_MEMORY` in
  `docker-compose.yml`, or raise Docker Desktop's memory allocation.
- **`docker compose up` fails to find an image tag**: image versions
  (`apache/airflow:2.9.3-python3.11`, `apache/spark:3.5.9`) are pinned for
  reproducibility; if a tag has since been pulled from its registry, bump the
  patch version in `docker-compose.yml` / `docker/airflow/Dockerfile`. Note:
  this project intentionally uses the official `apache/spark` image rather
  than `bitnami/spark` -- Broadcom stopped publishing free pinned version
  tags for `bitnami/*` images on Docker Hub in 2025, so `bitnami/spark:X.Y.Z`
  tags now 404 for anything but `latest`.
- **`ingest_to_bronze` fails with a 403/404 downloading from TLC**: NYC TLC
  occasionally reorganizes or lags recent months -- pick an older, definitely-
  published month (2023 dates are safe) when triggering manually.
- **First DAG run is slow**: that's Ivy resolving `hadoop-aws` /
  `aws-java-sdk-bundle` from Maven Central. Subsequent runs reuse the
  `ivy_cache/` directory and are much faster.
- **`java.io.FileNotFoundException` writing to `/home/airflow/.ivy2/cache/...`**:
  this means `ivy_cache` got created as a Docker named volume somewhere along
  the way instead of the bind mount it's supposed to be (named volumes default
  to root-owned, unwritable by the non-root airflow container). Check
  `docker-compose.yml` has `./ivy_cache:/home/airflow/.ivy2`, not
  `ivy_cache:/home/airflow/.ivy2` -- if you still have a stray named volume
  from before this was fixed, `docker volume ls` / `docker volume rm` it.
- **`aggregate_to_gold` fails to connect to Postgres / `database "warehouse"
  does not exist`**: the `warehouse` database is created by
  [postgres-init/init-warehouse-db.sql](postgres-init/init-warehouse-db.sql),
  which only runs the *first* time the `postgres_data` volume is initialized.
  If you had an older version of this stack running before `warehouse` was
  added, that volume is stale -- `docker compose down -v` and `docker compose
  up -d` again for a fresh init (this wipes Postgres/MinIO data, not your code).
- **`clean_to_silver` succeeds but writes 0 rows**: check the filters in
  [spark_jobs/bronze_to_silver.py](spark_jobs/bronze_to_silver.py) --
  in particular the `year`/`month` match against `pickup_datetime`. If the
  month you triggered has unusual data (or you're testing with a tiny/synthetic
  file), it's easy for every row to fail one of the sanity filters.
- **`aggregate_to_gold` fails with `numeric field overflow`**: a value
  computed in the aggregation is too large for its column's
  `NUMERIC(precision, scale)` (e.g. `avg_trip_miles NUMERIC(6, 2)` caps out
  around 9999.99). This has already happened once for real here: a single raw
  trip with a `trip_distance` in the tens of thousands of miles (bad GPS
  data, not a real trip) made it through to silver and dominated an average
  for a low-volume zone/day. The fix lives in `bronze_to_silver.py` (an upper
  bound on `trip_distance`), not in widening the Postgres column -- garbage
  should be filtered before it reaches gold, not accommodated once it's
  there. If you hit a fresh case of this, find and filter the offending
  value upstream, then re-run `clean_to_silver` **and** `aggregate_to_gold`
  for that month (clearing just `aggregate_to_gold` re-reads the same bad
  silver data and fails the same way).
