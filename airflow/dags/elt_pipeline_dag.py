import os
import shutil
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


# ---------------------------------------------------------------------------
# Ensure the src package is importable inside Airflow worker processes
# ---------------------------------------------------------------------------
_AIRFLOW_HOME = "/opt/airflow"
if _AIRFLOW_HOME not in sys.path:
    sys.path.insert(0, _AIRFLOW_HOME)


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

# dbt project / profiles directory inside the isolated dbt container
_DBT_CONTAINER_NAME = "dbt"
_DBT_PROJECT_DIR = "/usr/app/dbt"
_DBT_PROFILES_DIR = "/usr/app/dbt"

# Root directory for run-scoped Parquet temp files
_TMP_ROOT = "/tmp/elt_pipeline"

# Validation report destination (mapped to ./airflow/logs/ on the host)
_VALIDATION_REPORT_PATH = Path("/opt/airflow/logs/validation_report.json")

# Set True now that packages.yml is populated
_RUN_DBT_DEPS: bool = True

DEFAULT_ARGS = {
    "owner": "Haithamich",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}


# ---------------------------------------------------------------------------
# Task 1 — Extract from PostgreSQL
# ---------------------------------------------------------------------------

def _extract_postgres(**context) -> None:
    """
    Airflow task callable: extract + validate from PostgreSQL → Parquet files.

    Reads every table from the PostgreSQL ``raw`` schema, validates rows via
    Pydantic schemas (invalid rows are skipped and logged), then writes one
    Parquet file per table to a run-scoped temp directory.

    XCom output (metadata only, never the dataset itself):
        - ``file_paths``: ``Dict[str, str]`` — table → Parquet file path.
        - ``temp_dir``:   ``str``            — temp directory path for cleanup.
    """
    import pandas as pd

    from src.extract.postgres import PostgresExtractor
    from src.utils.dataframe import records_to_dataframe

    # Run-scoped temp directory prevents collisions between concurrent runs
    run_id_safe = (
        context["run_id"]
        .replace(":", "_")
        .replace("+", "_")
        .replace(" ", "_")
    )
    temp_dir = os.path.join(_TMP_ROOT, run_id_safe)
    os.makedirs(temp_dir, exist_ok=True)

    extractor = PostgresExtractor(
        report_path=_VALIDATION_REPORT_PATH,
    )

    try:
        data = extractor.extract()
    finally:
        extractor.close()

    # Persist each table to a typed Parquet file
    file_paths: dict = {}
    for table_name, records in data.items():
        if not records:
            continue
        df = records_to_dataframe(records)
        path = os.path.join(temp_dir, f"{table_name}.parquet")
        df.to_parquet(path, index=False, engine="pyarrow")
        file_paths[table_name] = path

    # XCom: file paths (metadata) only — never the dataset itself
    context["ti"].xcom_push(key="file_paths", value=file_paths)
    context["ti"].xcom_push(key="temp_dir", value=temp_dir)


# ---------------------------------------------------------------------------
# Task 2 — Load into Snowflake
# ---------------------------------------------------------------------------

def _load_snowflake(**context) -> None:
    """
    Airflow task callable: read Parquet files → bulk-load into Snowflake RAW.

    Pulls ``file_paths`` from XCom (extract task), reconstructs DataFrames
    from the Parquet files, and calls ``SnowflakeLoader`` directly to perform
    full-refresh (TRUNCATE + ``write_pandas``) for each table.

    Temp files are deleted after a successful load.

    XCom output:
        - ``rows_loaded``: ``Dict[str, int]`` — table → rows loaded.
    """
    import pandas as pd

    from src.load.snowflake import SnowflakeLoader
    from src.utils.dataframe import records_to_dataframe

    file_paths: dict = context["ti"].xcom_pull(
        task_ids="extract_postgres", key="file_paths"
    )
    temp_dir: str = context["ti"].xcom_pull(
        task_ids="extract_postgres", key="temp_dir"
    )

    if not file_paths:
        raise ValueError(
            "No file paths received from extract_postgres. "
            "Extraction may have produced zero valid records."
        )

    # Re-hydrate records from Parquet
    data: dict = {}
    for table_name, path in file_paths.items():
        df = pd.read_parquet(path, engine="pyarrow")
        data[table_name] = df.to_dict(orient="records")

    loader = SnowflakeLoader()
    try:
        loader.connect()
        results = loader.load(data)
    finally:
        loader.close()

    # Clean up run-scoped temp directory
    if temp_dir and os.path.isdir(temp_dir):
        shutil.rmtree(temp_dir, ignore_errors=True)

    # XCom: row counts metadata only
    context["ti"].xcom_push(key="rows_loaded", value=results)


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
with DAG(
    dag_id="elt_pipeline",
    description=(
        "Full-refresh ELT: PostgreSQL RAW → Snowflake RAW → dbt staging → dbt marts"
    ),
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["elt", "postgres", "snowflake", "dbt"],
) as dag:

    # ------------------------------------------------------------------
    # Task 1 — Extract from PostgreSQL
    # ------------------------------------------------------------------
    extract_postgres = PythonOperator(
        task_id="extract_postgres",
        python_callable=_extract_postgres,
        doc_md="""
        **Extract PostgreSQL**

        Reads all tables from PostgreSQL ``raw`` schema. Validates every row
        via Pydantic schemas — invalid rows are skipped and logged. Valid rows
        are saved as Parquet files; file paths are passed to the next task via
        XCom. A validation report is saved to ``logs/validation_report.json``.
        """,
    )

    # ------------------------------------------------------------------
    # Task 2 — Load into Snowflake
    # ------------------------------------------------------------------
    load_snowflake = PythonOperator(
        task_id="load_snowflake",
        python_callable=_load_snowflake,
        doc_md="""
        **Load Snowflake**

        Reads Parquet files from the extract task. Truncates each Snowflake RAW
        table and bulk-loads via ``write_pandas()`` (full-refresh strategy).
        Temp files are cleaned up after a successful load.
        """,
    )

    # ------------------------------------------------------------------
    # Task 3 — dbt deps (executes inside standalone dbt container)
    # ------------------------------------------------------------------
    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=(
            f"docker exec {_DBT_CONTAINER_NAME} dbt deps "
            f"--project-dir {_DBT_PROJECT_DIR} "
            f"--profiles-dir {_DBT_PROFILES_DIR} "
            f"--no-version-check"
        )
        if _RUN_DBT_DEPS
        else "echo 'dbt deps skipped — set _RUN_DBT_DEPS=True once packages.yml is populated.'",
        doc_md="""
        **dbt deps**

        Executes `dbt deps` inside the isolated `dbt` container.
        """,
    )

    # ------------------------------------------------------------------
    # Task 4 — dbt run (executes inside standalone dbt container)
    # ------------------------------------------------------------------
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"docker exec {_DBT_CONTAINER_NAME} dbt run "
            f"--project-dir {_DBT_PROJECT_DIR} "
            f"--profiles-dir {_DBT_PROFILES_DIR} "
            f"--no-version-check"
        ),
        doc_md="""
        **dbt Run**

        Executes `dbt run` inside the isolated `dbt` container.
        Transforms raw data into staging and core/analytics marts in Snowflake.
        """,
    )

    # ------------------------------------------------------------------
    # Task 5 — dbt test (executes inside standalone dbt container)
    # ------------------------------------------------------------------
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"docker exec {_DBT_CONTAINER_NAME} dbt test "
            f"--project-dir {_DBT_PROJECT_DIR} "
            f"--profiles-dir {_DBT_PROFILES_DIR} "
            f"--no-version-check"
        ),
        doc_md="""
        **dbt Test**

        Executes `dbt test` inside the isolated `dbt` container.
        Asserts data quality rules across raw sources, staging, and marts.
        """,
    )

    # ------------------------------------------------------------------
    # Task dependency chain
    # ------------------------------------------------------------------
    extract_postgres >> load_snowflake >> dbt_deps >> dbt_run >> dbt_test
