# Fakecommerce Pipeline — Airflow + dbt + PostgreSQL

End-to-end data pipeline that extracts e-commerce data from a public API,
loads it into a raw layer in PostgreSQL, transforms it into a dimensional
model with dbt, runs data quality tests, and feeds a Power BI dashboard.

Everything is orchestrated with Apache Airflow running on Docker.

## Project Context and Problem

I wanted to build a pipeline that looked like a real production one instead
of a notebook: orchestration, layered architecture, data quality tests and a
final consumption layer, all with free tools and running locally.

The goals were to:

- Design a medallion architecture (raw → staging → marts) instead of loading
  everything into a single table.
- Add checks that stop the pipeline before it corrupts data downstream.
- Automate dbt from the orchestrator, so transformations and tests are part
  of the same run and not a manual step afterwards.

## Architecture

```
DummyJSON API
     │
     ▼
[ sensor ] api_is_available          ← does the API respond?
     │
     ▼
raw schema        (PostgreSQL)        products · customers · carts
     │
     ▼
[ sensor ] table_exists               ← did the raw table actually land?
     │
     ▼
staging schema    (dbt, views)        6 models
     │
     ▼
marts schema      (dbt, tables)       core · finance · marketing
     │
     ▼
dbt test                              ~36 tests
     │
     ▼
Power BI dashboard
```

The DAG runs weekly, Sundays at 12:00 (`schedule_interval="0 12 * * 0"`).

## Why These Technologies

| Technology | Reason |
|---|---|
| Apache Airflow | Orchestration with dependencies, sensors and retries. Running on Docker keeps the environment reproducible. |
| PostgreSQL | Analytical warehouse for this project. Handles concurrent writes, which is what DuckDB could not do here. |
| dbt | SQL transformations as versioned code, with lineage between models and tests declared next to the model. |
| Docker Compose | One command to bring up Airflow, the scheduler and Postgres. |
| psycopg2 + execute_values | Batch inserts, much faster than row-by-row loading. |
| Power BI | Consumption layer on top of the marts. |

## Data Model

**Staging — 6 models, materialized as views**

`stg_products` · `stg_product_dimensions` · `stg_product_reviews` ·
`stg_product_tags` · `stg_customers` · `stg_carts`

Products arrive with nested structures (tags, reviews, dimensions), so they
are unnested into separate staging models rather than kept as raw JSON.

**Marts — 5 models, materialized as tables**

| Domain | Model | Grain |
|---|---|---|
| core | `dim_customers` | one row per customer |
| core | `dim_products` | one row per product, enriched with tags, ratings and reviews |
| core | `fact_sales` | one row per cart line (cart × product) |
| finance | `fact_revenue` | revenue aggregation |
| marketing | `fact_product_popularity` | product performance |

Marts are split by business domain so each team consumes its own area.

## Data Quality

Around 36 tests declared in `schema.yml` files and executed by `dbt test` as
the last task of the DAG:

- `unique` and `not_null` on every primary key
- `not_null` on the fields the dashboard depends on
- `relationships` between `fact_sales.customer_id` and `dim_customers` —
  referential integrity, so an orphan sale fails the run instead of showing
  up as a silent gap in the report

If a test fails, the DAG fails. Bad data does not reach Power BI.

## Challenges and Solutions

**Challenge 1: DuckDB locks**

The pipeline originally wrote to a DuckDB file. As soon as more than one task
touched it, writes started failing on locks — DuckDB is an embedded engine
and does not handle concurrent writers.

*Solution:* migrated the warehouse to PostgreSQL. Beyond fixing the locks,
this enabled the dbt-postgres adapter and a direct Power BI connection, which
the file-based version could not offer.

**Challenge 2: a stopped pipeline looks like a healthy one**

If the API is down, the DAG would happily create empty tables and the
dashboard would keep showing the previous numbers, looking fine.

*Solution:* two `PythonSensor` checks. The first verifies the API responds
before extracting anything. The second verifies the raw table actually exists
before the next load runs. The pipeline stops at the failure instead of
propagating it.

**Challenge 3: re-running the DAG duplicated data**

*Solution:* each load does `TRUNCATE` and then inserts. The raw layer holds a
full snapshot, so the DAG is idempotent — running it twice leaves the same
state as running it once.

**Challenge 4: the API paginates**

DummyJSON returns a maximum of 100 records per request.

*Solution:* a first request reads the `total` field, and the loader iterates
in pages of 100 until it has every record.

## How to Run

```bash
cp .env.example .env        # fill in your own values
docker compose up --build
```

Airflow UI at http://localhost:8080.

Generate your own Fernet key before starting:

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

## Structure

```
dags/fakecommerce_etl.py     the DAG: sensors, extraction, load, dbt
dbt/                         dbt project (models, tests, profiles template)
Dockerfile                   Airflow image
docker-compose.yml           Airflow + scheduler + Postgres
.env.example                 environment variables template
```

## Potential Improvements

- Incremental models in dbt instead of a full snapshot on every run.
- Move the warehouse to BigQuery and the orchestration to Cloud Composer.
- Alerts on DAG failure and on stale data, similar to the CloudWatch alarms
  I built at work.
- `dbt docs` published so the lineage is browsable.
