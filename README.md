# Shipping and Return Demand Forecasting Pipeline

A data engineering project that streams shipping and return orders through Kafka, validates and transforms them with Spark Structured Streaming, loads them into a Postgres star schema, and orchestrates the steps with Airflow (Astro CLI).

## Architecture

```
CSV / Parquet / API producers
        |
        v
  Kafka topic: raw-orders
        |
        v
Spark Structured Streaming  --> good orders / bad orders (validation)
        |
        v
Postgres staging_db  -->  Spark loaders  -->  Postgres warehouse_db (star schema)
                                                  |
                                                  v
                                            fact_forecast
        ^
        |
Airflow DAG (full_batch_pipeline) orchestrates every step
```

### Components

| Folder | What it does |
| --- | --- |
| `kafka/` | Producers that publish orders (CSV, Parquet) and dimension data to Kafka. |
| `spark_jobs/` | Spark jobs: stream from Kafka to the lake, stage to Postgres, load dimensions, load the order fact table and the forecast table. |
| `db/` | Scripts and SQL (`db/sql/dwh_schema.sql`) that create the staging database and the warehouse tables. |
| `dags/` | Astro Airflow project. `main_pipline.py` defines the `full_batch_pipeline` DAG. |
| `docker/` | Compose files for Kafka (with Zookeeper), Spark and Postgres. |
| `tests/` | Unit tests (`tests/Unit-testing/`), sample data (`tests/data/`) and data generators. |

### Data model (star schema)

- Dimensions: `dim_customer`, `dim_product_category`, `dim_destination`, `dim_date`
- Facts: `fact_order` (one row per order, with quantity, source and ingest time) and `fact_forecast`
- The forecast job computes the average quantity per customer, product category and destination per date, and writes it to `fact_forecast`.

## Running locally

Requirements: Docker, Python 3.11+, the [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli).

1. Copy `.env.example` to `.env` and set your own values.
2. Start the infrastructure:
   ```
   docker compose -f docker/postgres-compose.yml up -d
   docker compose -f docker/kafka-compose.yml up -d
   docker compose -f docker/spark-compose.yml up -d
   ```
3. Create the databases and tables: run `db/create_staging_db.py`, `db/create_staging_table.py` and `db/create_dwh_tables.py`.
4. Install Python dependencies: `pip install -r requirements.txt`.
5. The Spark jobs need the Kafka and PostgreSQL JDBC jars (Spark 3.5, Kafka connector 0.10_2.12-3.5.0, kafka-clients 3.5.1, PostgreSQL 42.7.7, commons-pool2 2.11.1). They are not stored in this repo. Download them into `spark_jobs/jars/`.
6. Start Airflow: `cd dags && astro dev start`, open http://localhost:8080 and trigger `full_batch_pipeline`. You can also run the producers and Spark jobs by hand.
7. Run the tests: `pytest tests/Unit-testing`.

## What this project demonstrates

- Streaming ingestion with Kafka producers fed from several source formats
- Spark Structured Streaming for validation and loading
- Dimensional modeling with a Postgres star schema
- Workflow orchestration with Airflow DAGs on the Astro runtime
- Unit tests for the Spark jobs, the forecast logic and the DAG

## Status

Work in progress. This repository is private while it is being reviewed.
