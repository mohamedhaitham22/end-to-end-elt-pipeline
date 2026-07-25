# 📦 End-to-End ELT Pipeline

A production-style **ELT (Extract–Load–Transform)** pipeline that moves e-commerce operational data from **PostgreSQL** into a **Snowflake** data warehouse, then transforms it through **staging** and **marts** layers using **dbt** — all orchestrated by **Apache Airflow** and fully containerized with **Docker Compose**.

<p align="center">
  <img src="https://img.shields.io/badge/python-3.12-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python 3.12">
  <img src="https://img.shields.io/badge/Airflow-2.10.5-017CEE?style=for-the-badge&logo=apache-airflow&logoColor=white" alt="Airflow 2.10.5">
  <img src="https://img.shields.io/badge/dbt-1.8-FF694B?style=for-the-badge&logo=dbt&logoColor=white" alt="dbt 1.8">
  <img src="https://img.shields.io/badge/Snowflake-29B5E8?style=for-the-badge&logo=snowflake&logoColor=white" alt="Snowflake">
  <img src="https://img.shields.io/badge/PostgreSQL-17-4169E1?style=for-the-badge&logo=postgresql&logoColor=white" alt="PostgreSQL 17">
  <img src="https://img.shields.io/badge/Docker_Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white" alt="Docker Compose">
  <img src="https://img.shields.io/badge/License-MIT-green?style=for-the-badge&logo=opensourceinitiative&logoColor=white" alt="License: MIT">
</p>

---

## 📑 Table of Contents

<details open>
<summary>Click to expand</summary>

&nbsp;

- [Architecture](#-architecture)
- [Tech Stack](#-tech-stack)
- [Features](#-features)
- [Project Structure](#-project-structure)
- [Pipeline Workflow](#-pipeline-workflow)
- [Data Flow](#-data-flow)
- [Prerequisites](#-prerequisites)
- [Installation](#-installation)
- [Environment Variables](#-environment-variables)
- [Running with Docker Compose](#-running-with-docker-compose)
- [Airflow](#-airflow)
- [dbt](#-dbt)
- [Snowflake Schema Design](#-snowflake-schema-design)
- [Usage](#-usage)
- [Monitoring](#-monitoring)
- [Future Improvements](#-future-improvements)
- [License](#-license)
- [Author](#-author)

</details>

---

## 🏗 Architecture

<p align="center">
  <img src="docs/System%20Architecture%20Diagram.png" alt="System Architecture Diagram" width="850">
</p>


---

## 🛠 Tech Stack

| Layer               | Technology                                                        |
| :------------------ | :---------------------------------------------------------------- |
| **Source**           | PostgreSQL 17                                                     |
| **Orchestration**    | Apache Airflow 2.10.5                                             |
| **Extract & Load**   | Python · SQLAlchemy · Pandas · PyArrow · Snowflake Connector      |
| **Validation**       | Pydantic v2                                                       |
| **Configuration**    | pydantic-settings                                                 |
| **Warehouse**        | Snowflake                                                         |
| **Transform**        | dbt-core 1.8 · dbt-snowflake                                     |
| **dbt Packages**     | dbt_utils 1.1.1                                                   |
| **Containerization** | Docker & Docker Compose                                           |
| **Language**         | Python 3.12                                                       |

---

## ✨ Features

- **Modular Python EL pipeline** — extraction, loading, schemas, and utilities are isolated into dedicated packages (`src/extract`, `src/load`, `src/schema`, `src/utils`).
- **Row-level Pydantic validation** — every row extracted from PostgreSQL is validated against strict Pydantic v2 schemas before loading. Invalid rows are skipped and recorded, never silently dropped.
- **Structured validation reports** — a JSON validation report is generated per run and persisted to `airflow/logs/validation_report.json`, capturing per-table and per-row error detail.
- **Parquet intermediate storage** — validated datasets are serialized to Parquet files (via PyArrow) between the extract and load Airflow tasks, avoiding large payloads in XCom.
- **Full-refresh Snowflake load** — each run truncates the RAW tables and bulk-loads fresh data using `write_pandas()`.
- **dbt transformation layers** — staging (views) and marts (tables) with documented schema tests (`unique`, `not_null`, `relationships`, `accepted_values`).
- **Dimensional modeling** — core dimension tables (`dim_customers`, `dim_products`) and fact tables (`fact_orders`, `fact_payments`) alongside analytics marts (`daily_sales`, `sales_summary`, `customer_lifetime_value`, `top_products`).
- **Airflow DAG orchestration** — a single linear DAG (`elt_pipeline`) with five tasks, scheduled `@daily` with retry logic and no catchup.
- **Docker Compose environment** — six services (PostgreSQL, pgAdmin, dbt, Airflow init, webserver, scheduler) defined in a single `docker-compose.yml`.
- **Environment-driven configuration** — all credentials and settings are loaded from `.env` via `pydantic-settings`, with an `.env.example` template provided.
- **Thread-safe database manager** — a singleton `DatabaseManager` class with double-checked locking for safe connection pooling.
- **Structured logging** — hierarchical Python logging with console + file handlers, configurable log level, and per-module logger names.
- **Execution timing** — a context-manager `Timer` class tracks and formats elapsed time for each pipeline phase.

---

## 📁 Project Structure

<details>
<summary>Click to expand full tree</summary>

&nbsp;

```
end-to-end-elt-pipeline/
│
├── airflow/
│   ├── config/                        # Airflow configuration
│   ├── dags/
│   │   └── elt_pipeline_dag.py        # Main Airflow DAG definition
│   ├── logs/                          # Task logs & validation reports
│   └── plugins/                       # Custom Airflow plugins
│
├── dbt/
│   ├── dbt_project.yml                # dbt project configuration
│   ├── profiles.yml                   # Snowflake connection profile
│   ├── packages.yml                   # dbt packages (dbt_utils)
│   ├── models/
│   │   ├── staging/                   # Staging views
│   │   │   ├── sources.yml            # Source definitions (Snowflake RAW)
│   │   │   ├── schema.yml             # Column tests & docs
│   │   │   ├── stg_customers.sql
│   │   │   ├── stg_products.sql
│   │   │   ├── stg_orders.sql
│   │   │   ├── stg_order_items.sql
│   │   │   └── stg_payments.sql
│   │   └── marts/
│   │       ├── core/                  # Dimensional model (dims & facts)
│   │       │   ├── schema.yml
│   │       │   ├── dim_customers.sql
│   │       │   ├── dim_products.sql
│   │       │   ├── fact_orders.sql
│   │       │   └── fact_payments.sql
│   │       └── analytics/             # Analytical aggregates
│   │           ├── schema.yml
│   │           ├── daily_sales.sql
│   │           ├── sales_summary.sql
│   │           ├── customer_lifetime_value.sql
│   │           └── top_products.sql
│   ├── analyses/
│   ├── macros/
│   ├── seeds/
│   ├── snapshots/
│   └── tests/
│
├── docker/
│   ├── airflow/
│   │   ├── Dockerfile                 # apache/airflow:2.10.5-python3.12
│   │   ├── requirements.txt
│   │   └── .dockerignore
│   └── dbt/
│       ├── Dockerfile                 # python:3.12-slim
│       └── requirements.txt           # dbt-snowflake~=1.8.0
│
├── src/
│   ├── __init__.py
│   ├── config/
│   │   ├── settings.py                # Pydantic Settings (.env loader)
│   │   └── database.py                # Thread-safe singleton DatabaseManager
│   ├── extract/
│   │   ├── base.py                    # Abstract BaseExtractor (ABC)
│   │   ├── postgres.py                # PostgresExtractor
│   │   └── report.py                  # ValidationReport
│   ├── load/
│   │   └── snowflake.py               # SnowflakeLoader
│   ├── pipeline/
│   │   └── etl.py                     # ETLPipeline orchestrator
│   ├── schema/                        # Pydantic v2 schemas
│   │   ├── customer.py
│   │   ├── product.py
│   │   ├── order.py
│   │   ├── order_item.py
│   │   └── payment.py
│   └── utils/
│       ├── logger.py                  # Hierarchical logging
│       ├── timer.py                   # Timer context manager
│       ├── dataframe.py               # records → DataFrame
│       ├── chunks.py                  # Batch iterator
│       └── helpers.py                 # Backward-compatible re-exports
│
├── sql/
│   ├── create.sql                     # PostgreSQL DDL (raw.*)
│   └── load.sql                       # COPY commands to seed CSVs
│
├── data/                              # Sample CSV datasets (gitignored)
│
├── scripts/
│   ├── check.py                       # CSV encoding detection
│   └── clean.py                       # CSV encoding cleanup
│
├── docs/
│   └── System Architecture Diagram.drawio.png
│
├── docker-compose.yml                 # Full environment (6 services)
├── .env.example                       # Environment variable template
├── .gitignore
└── README.md
```

</details>

---

## 🔄 Pipeline Workflow

The Airflow DAG **`elt_pipeline`** executes the following task chain on a `@daily` schedule:

```
extract_postgres  →  load_snowflake  →  dbt_deps  →  dbt_run  →  dbt_test
```

| #   | Task               | Type             | Description                                                                                                                                    |
| :-: | :----------------- | :--------------- | :--------------------------------------------------------------------------------------------------------------------------------------------- |
|  1  | `extract_postgres` | `PythonOperator` | Reads all tables from the `raw` schema, validates each row via Pydantic, writes valid rows to run-scoped Parquet files. Pushes file paths to XCom. |
|  2  | `load_snowflake`   | `PythonOperator` | Reads Parquet files from XCom paths, truncates Snowflake RAW tables, bulk-loads via `write_pandas()`. Cleans up temp files on success.         |
|  3  | `dbt_deps`         | `BashOperator`   | Runs `dbt deps` inside the standalone `dbt` container (togglable via `_RUN_DBT_DEPS` flag).                                                   |
|  4  | `dbt_run`          | `BashOperator`   | Runs `dbt run` — builds staging views and marts tables in Snowflake.                                                                          |
|  5  | `dbt_test`         | `BashOperator`   | Runs `dbt test` — asserts data quality rules across all layers.                                                                                |

> [!IMPORTANT]
> Datasets are **never** passed through XCom. Only file-path metadata is pushed to avoid overloading Airflow's metadata database. Parquet files serve as the intermediate handoff format between tasks.

---

## 📊 Data Flow

```
┌─────────────┐     ┌──────────────────────┐     ┌──────────────────────┐
│ PostgreSQL   │     │   Python EL Pipeline │     │   Snowflake          │
│ (raw schema) │────▶│  Extract + Validate  │────▶│   RAW schema         │
│              │     │  (Pydantic + Parquet) │     │   (5 tables)         │
└─────────────┘     └──────────────────────┘     └────────┬─────────────┘
                                                          │
                                                     dbt run
                                                          │
                                                ┌─────────▼──────────┐
                                                │  STAGING schema    │
                                                │  (5 views)         │
                                                └─────────┬──────────┘
                                                          │
                                                ┌─────────▼──────────┐
                                                │  MARTS schema      │
                                                │  ┌───────────────┐ │
                                                │  │ core/         │ │
                                                │  │  dim_customers│ │
                                                │  │  dim_products │ │
                                                │  │  fact_orders  │ │
                                                │  │  fact_payments│ │
                                                │  ├───────────────┤ │
                                                │  │ analytics/    │ │
                                                │  │  daily_sales  │ │
                                                │  │  sales_summary│ │
                                                │  │  customer_ltv │ │
                                                │  │  top_products │ │
                                                │  └───────────────┘ │
                                                └────────────────────┘
```

<details>
<summary><strong>Staging Models</strong> — materialized as views</summary>

&nbsp;

| Model               | Transformations                                                     |
| :------------------- | :----------------------------------------------------------------- |
| `stg_customers`      | Trim whitespace, lowercase email, cast types, coalesce booleans    |
| `stg_products`       | Trim strings, cast numeric fields                                  |
| `stg_orders`         | Trim strings, cast dates and decimals                              |
| `stg_order_items`    | Cast IDs and numeric fields                                        |
| `stg_payments`       | Trim strings, cast dates and decimals                              |

</details>

<details>
<summary><strong>Marts — Core</strong> — materialized as tables</summary>

&nbsp;

| Model            | Description                                                            |
| :--------------- | :--------------------------------------------------------------------- |
| `dim_customers`  | Customer dimension with aggregated order counts, LTV, first/last order dates |
| `dim_products`   | Product dimension with cumulative sales and profit metrics             |
| `fact_orders`    | Order fact with line-item aggregates, net amounts, payment status       |
| `fact_payments`  | Payment fact with individual transaction details                       |

</details>

<details>
<summary><strong>Marts — Analytics</strong> — materialized as tables</summary>

&nbsp;

| Model                     | Description                                                   |
| :------------------------ | :------------------------------------------------------------ |
| `daily_sales`             | Daily revenue, order counts, and average order value          |
| `sales_summary`           | Single-row executive KPI summary across all orders            |
| `customer_lifetime_value` | Customer LTV segmentation into High / Medium / Low / No Purchase tiers |
| `top_products`            | Ranked product catalog by total revenue and units sold        |

</details>

---

## 📋 Prerequisites

| Requirement           | Details                                                        |
| :-------------------- | :------------------------------------------------------------- |
| **Docker**            | Docker Engine + Docker Compose v2                              |
| **Snowflake Account** | A warehouse, database, and user credentials                    |
| **Sample Data**       | Five CSV files in `data/` (see table below)                    |

**Source data files:**

| File              | Description            |
| :---------------- | :--------------------- |
| `customers.csv`   | Customer records       |
| `products.csv`    | Product catalog        |
| `orders.csv`      | Order transactions     |
| `order_items.csv` | Order line items       |
| `payments.csv`    | Payment transactions   |

> [!NOTE]
> These files are loaded into PostgreSQL on first run using the SQL scripts in `sql/`.

---

## 🚀 Installation

**1.** Clone the repository

```bash
git clone https://github.com/<your-username>/end-to-end-elt-pipeline.git
cd end-to-end-elt-pipeline
```

**2.** Create your environment file

```bash
cp .env.example .env
```

**3.** Edit `.env` and fill in all required values → see [Environment Variables](#-environment-variables)

**4.** Place CSV data files in the `data/` directory

**5.** Seed the PostgreSQL database (after Docker starts)

```bash
# Create the schema and tables
docker exec -i postgres psql -U <POSTGRES_USER> -d <POSTGRES_DB> -f /sql/create.sql

# Load CSV data into PostgreSQL
docker exec -i postgres psql -U <POSTGRES_USER> -d <POSTGRES_DB> -f /sql/load.sql
```

---

## ⚙ Environment Variables

All configuration is driven by a single `.env` file.

<details>
<summary>Click to expand full variable reference</summary>

&nbsp;

#### Application

| Variable  | Description               | Example       |
| :-------- | :------------------------ | :------------ |
| `APP_ENV` | Application environment   | `development` |

#### PostgreSQL

| Variable            | Description                    | Example                                |
| :------------------ | :----------------------------- | :------------------------------------- |
| `POSTGRES_USER`     | PostgreSQL username            | `postgres`                             |
| `POSTGRES_PASSWORD` | PostgreSQL password            | `postgres`                             |
| `POSTGRES_DB`       | PostgreSQL database name       | `ECommerce`                            |
| `POSTGRES_HOST`     | PostgreSQL host (container)    | `postgres`                             |
| `POSTGRES_PORT`     | PostgreSQL port                | `5432`                                 |
| `DATABASE_URL`      | SQLAlchemy connection string   | `postgresql://user:pass@host:5432/db`  |

#### Airflow

| Variable                              | Description                  | Example                  |
| :------------------------------------ | :--------------------------- | :----------------------- |
| `AIRFLOW__CORE__EXECUTOR`             | Executor type                | `SequentialExecutor`     |
| `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` | Metadata DB connection       | `postgresql+psycopg2://…` |
| `AIRFLOW__CORE__LOAD_EXAMPLES`        | Load example DAGs            | `false`                  |
| `AIRFLOW_USERNAME`                    | Web UI username              | `admin`                  |
| `AIRFLOW_PASSWORD`                    | Web UI password              | `admin`                  |
| `AIRFLOW_FIRSTNAME`                   | Admin first name             | `Admin`                  |
| `AIRFLOW_LASTNAME`                    | Admin last name              | `User`                   |
| `AIRFLOW_ROLE`                        | Admin role                   | `Admin`                  |
| `AIRFLOW_EMAIL`                       | Admin email                  | `admin@example.com`      |

#### Snowflake

| Variable              | Description                | Example              |
| :-------------------- | :------------------------- | :------------------- |
| `SNOWFLAKE_ACCOUNT`   | Account identifier         | `abc12345.us-east-1` |
| `SNOWFLAKE_USER`      | Username                   | `PIPELINE_USER`      |
| `SNOWFLAKE_PASSWORD`  | Password                   | `••••••••`           |
| `SNOWFLAKE_WAREHOUSE` | Warehouse name             | `COMPUTE_WH`         |
| `SNOWFLAKE_DATABASE`  | Database name              | `ECOMMERCE`          |
| `SNOWFLAKE_SCHEMA`    | Raw schema name            | `RAW`                |
| `SNOWFLAKE_ROLE`      | Role                       | `ACCOUNTADMIN`       |

#### Logging

| Variable        | Description                    | Example            |
| :-------------- | :----------------------------- | :----------------- |
| `LOG_LEVEL`     | Python log level               | `INFO`             |
| `LOG_FILE_PATH` | Relative path for log output   | `logs/pipeline.log` |

#### pgAdmin

| Variable                 | Description         | Example          |
| :----------------------- | :------------------ | :--------------- |
| `PGADMIN_DEFAULT_EMAIL`  | pgAdmin login email | `admin@admin.com` |
| `PGADMIN_DEFAULT_PASSWORD` | pgAdmin password  | `admin`          |

</details>

---

## 🐳 Running with Docker Compose

```bash
# Build and start all services
docker compose up --build -d

# Check service health
docker compose ps
```

This brings up **six services**:

| Service             | Port   | Description                                        |
| :------------------ | :----: | :------------------------------------------------- |
| `postgres`          | `5432` | Source PostgreSQL database                          |
| `pgadmin`           | `5050` | PostgreSQL web admin interface                     |
| `dbt`               |   —    | Standalone dbt container (long-running)            |
| `airflow-init`      |   —    | DB migration + admin user creation (exits on done) |
| `airflow-webserver` | `8080` | Airflow web UI                                     |
| `airflow-scheduler` |   —    | Airflow task scheduler                             |

```bash
# Tear down
docker compose down

# Tear down and remove volumes
docker compose down -v
```

---

## 🌬 Airflow

Once services are running, access the Airflow web UI at:

```
http://localhost:8080
```

Login with the credentials specified in `AIRFLOW_USERNAME` / `AIRFLOW_PASSWORD`.

**DAG properties:**

| Property        | Value                                 |
| :-------------- | :------------------------------------ |
| DAG ID          | `elt_pipeline`                        |
| Schedule        | `@daily`                              |
| Catchup         | `False`                               |
| Max Active Runs | `1`                                   |
| Owner           | `data-engineering`                    |
| Retries         | `1` (5-minute delay)                  |
| Tags            | `elt` · `postgres` · `snowflake` · `dbt` |

> [!TIP]
> To trigger a manual run, click the **▶️ Play** button on the DAG in the Airflow UI.

---

## 🔧 dbt

The dbt project **`ecommerce_elt`** runs inside a dedicated container. Airflow executes dbt commands via `docker exec` against the `dbt` container.

**Project configuration:**

| Setting      | Value                       |
| :----------- | :-------------------------- |
| Project Name | `ecommerce_elt`             |
| Profile      | `ecommerce_elt`             |
| Target       | `dev`                       |
| Warehouse    | Snowflake                   |
| Threads      | `4`                         |
| Packages     | `dbt-labs/dbt_utils` v1.1.1 |

**Model materialization:**

| Layer                       | Materialization | Target Schema |
| :-------------------------- | :-------------: | :-----------: |
| `models/staging/`           |     `view`      |   `STAGING`   |
| `models/marts/core/`        |     `table`     |    `MARTS`    |
| `models/marts/analytics/`   |     `table`     |    `MARTS`    |

**dbt tests** — defined declaratively in `schema.yml` files:

- `unique` and `not_null` on all primary keys
- `relationships` for referential integrity across models
- `accepted_values` for enum columns (`gender`, `order_status`, `payment_status`, `ltv_tier`)

<details>
<summary>Running dbt manually</summary>

&nbsp;

```bash
# Enter the dbt container
docker exec -it dbt bash

# Run commands inside the container
dbt deps --project-dir /usr/app/dbt --profiles-dir /usr/app/dbt
dbt run  --project-dir /usr/app/dbt --profiles-dir /usr/app/dbt
dbt test --project-dir /usr/app/dbt --profiles-dir /usr/app/dbt
```

</details>

---

## ❄ Snowflake Schema Design

The pipeline creates and manages **three schemas** in Snowflake:

```
ECOMMERCE (database)
├── RAW         ← Loaded by Python EL pipeline (full-refresh)
├── STAGING     ← dbt views (cleaned + typed)
└── MARTS       ← dbt tables (dimensional model + analytics)
```

**RAW tables:** `CUSTOMERS` · `PRODUCTS` · `ORDERS` · `ORDER_ITEMS` · `PAYMENTS`

> [!WARNING]
> RAW tables must be **pre-created** in Snowflake before running the pipeline. The DDL in `sql/create.sql` is written for PostgreSQL — adapt it for Snowflake or create the equivalent tables manually.

---

## 🧪 Usage

### Full Pipeline Run (via Airflow)

1. Start the Docker environment → `docker compose up --build -d`
2. Seed PostgreSQL with sample data → see [Installation](#-installation)
3. Open Airflow at → `http://localhost:8080`
4. Enable and trigger the **`elt_pipeline`** DAG
5. Monitor task progress in the Airflow UI

### Extract & Load Only (without Airflow)

The `ETLPipeline` class can be used standalone:

```python
from pathlib import Path
from sqlalchemy import create_engine

from src.config import settings
from src.extract.postgres import PostgresExtractor
from src.load.snowflake import SnowflakeLoader
from src.pipeline.etl import ETLPipeline

engine = create_engine(settings.DATABASE_URL)
extractor = PostgresExtractor(engine=engine, report_path=Path("logs/report.json"))
loader = SnowflakeLoader()

pipeline = ETLPipeline(extractor, loader)
row_counts = pipeline.run()
# row_counts → {"customers": 10000, "orders": 50000, ...}
```

---

## 📡 Monitoring

| What                    | Where                                                              |
| :---------------------- | :----------------------------------------------------------------- |
| **Airflow task logs**   | Airflow UI → DAG → Task Instance → Log tab                        |
| **Validation report**   | `airflow/logs/validation_report.json`                              |
| **Pipeline file logs**  | Path configured via `LOG_FILE_PATH` env var                        |
| **PostgreSQL admin**    | pgAdmin at `http://localhost:5050`                                 |
| **Container health**    | `docker compose ps`                                                |

<details>
<summary>Validation report structure</summary>

&nbsp;

Each pipeline run produces a JSON validation report:

```json
{
  "generated_at": "2025-07-25T12:00:00+00:00",
  "summary": {
    "total_rows": 150000,
    "total_valid": 149980,
    "total_invalid": 20,
    "is_clean": false
  },
  "tables": {
    "customers": {
      "total_rows": 10000,
      "valid_rows": 9998,
      "invalid_rows": 2,
      "is_clean": false,
      "invalid_records": [
        { "row_index": 42, "errors": ["..."] }
      ]
    }
  }
}
```

</details>

---

## 🗺 Future Improvements

- [ ] Implement incremental loading strategy (replace full-refresh with merge/upsert)
- [ ] Add CI/CD pipeline (GitHub Actions for linting, dbt compilation, and tests)
- [ ] Add data freshness checks via `dbt source freshness`
- [ ] Implement alerting on pipeline failures (Slack / email notifications)
- [ ] Add unit tests for the Python extraction and loading modules
- [ ] Explore partitioning large Snowflake tables for query performance
- [ ] Add a BI layer (e.g., Metabase, Preset, or Lightdash) on top of the marts
- [ ] Support multiple environments (dev / staging / prod) with dbt targets

---

## 📄 License

<!-- TODO: Add a LICENSE file to the repository if one does not already exist. -->

This project is licensed under the **MIT License**. See [LICENSE](LICENSE) for details.

---

## 👤 Author

<!-- TODO: Replace with your actual name, GitHub handle, and links. -->

Built by **[Mohamed Haitham](https://github.com/mohamedhaitham22)**.

If you found this project useful, feel free to ⭐ the repository.
