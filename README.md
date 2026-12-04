# NYC Taxi Pipeline: Airflow + Spark + Apache Iceberg

A monthly data pipeline built as the final project of an Apache Airflow course. It takes one month of NYC Yellow Taxi trip data, cleans it, stores the valid rows in an Apache Iceberg table and computes the trip count and average trip duration per day. Everything runs in Docker.

## What it does

The DAG `nyc_taxi_monthly_iceberg` has four sequential tasks:

1. `ingest_raw`: resolves the month to process and checks that the raw Parquet file exists (the file is never modified).
2. `clean_data`: computes `duration_minutes`, rejects rows with a missing pickup/dropoff time or a duration <= 0, and logs the number of input, valid and rejected rows.
3. `load_to_iceberg`: writes the valid rows to the Iceberg table `iceberg.nyc_taxi.yellow_trips`.
4. `analyze_daily`: runs `dags/sql/daily_trips.sql` and logs one row per day (trip date, trip count, average duration in minutes).

Result for 2025-10: 4,428,699 input rows, 4,360,731 valid, 67,968 rejected.

## Design notes

- **Schedule:** monthly (`CronDataIntervalTimetable("@monthly")`). A scheduled run processes the month that just ended. Retries: 3, with a 2-minute delay.
- **Manual runs / reprocessing:** trigger the DAG with the `month` parameter (`YYYY-MM`, e.g. `2025-10`).
- **Re-runs are safe:** the table has a `source_month` column and a re-run atomically replaces only that month's rows, so no duplicates are created.
- **Engine and catalog:** Spark in local mode with an Iceberg JDBC catalog stored in PostgreSQL. The reasoning is explained in the report.

## Stack

| Component | Version |
|---|---|
| Apache Airflow | 3.4.0 |
| Apache Spark (PySpark) | 4.1.2 |
| Apache Iceberg (Spark runtime) | 1.12.0 |
| Java (OpenJDK) | 21 |
| PostgreSQL / Redis | 16 / 7.2 |
| PostgreSQL JDBC driver | 42.7.14 |

## Repository layout

- `Dockerfile`: Airflow image extended with Java, PySpark, the Iceberg runtime and the PostgreSQL driver
- `docker-compose.yaml`: the official Airflow compose file plus the Iceberg settings and a `data/` volume
- `dags/taxi_pipeline_dag.py`: the DAG
- `dags/taxi_processing.py`: the processing functions
- `dags/sql/daily_trips.sql`: the daily analysis query
- `docs/`: the project report (Persian)

## Run it

Requirements: Docker with Docker Compose v2.

1. Create the folders and add the raw file `yellow_tripdata_2025-10.parquet` (from the NYC TLC Trip Record Data page) to `data/raw/`:

   ```bash
   mkdir -p data/raw logs plugins config
   ```

2. Create a `.env` file with three lines. Use the output of `id -u` for `AIRFLOW_UID`, and generate the key with the second command:

   ```
   AIRFLOW_UID=1000
   FERNET_KEY=<generated key>
   AIRFLOW_IMAGE_NAME=airflow-spark-iceberg:1.0
   ```

   ```bash
   id -u
   docker run --rm apache/airflow:3.4.0 python -c 'from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())'
   ```

3. Build the image and start the services:

   ```bash
   docker build -t airflow-spark-iceberg:1.0 .
   docker compose up -d postgres
   docker compose exec postgres psql -U airflow -c "CREATE DATABASE iceberg_catalog;"
   docker compose up airflow-init
   docker compose up -d
   ```

4. Open http://localhost:8080 (user `airflow`, password `airflow`), unpause `nyc_taxi_monthly_iceberg`, click Trigger and set `month` to `2025-10`.

## Limitations

- The pipeline reads local files and does not download data. A scheduled run for a month without a file in `data/raw/` fails with a clear `FileNotFoundError`.
- Spark runs in local mode (2 cores, 2 GB) and the Iceberg warehouse is on local disk. The credentials in the compose file are demo values.
