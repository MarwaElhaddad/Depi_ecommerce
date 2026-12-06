# =============================================================================
# DAG: ecommerce_etl_pipeline
# Purpose: End-to-end e-commerce ETL & Data Warehouse orchestration:
#   1. load_to_ods          : Ingest raw CSV files -> DuckDB `ods` schema
#   2. transform_to_stg     : Clean, type-cast, deduplicate & generate surrogate
#                             keys via PySpark -> DuckDB `stg` schema
#   3. build_dwh_star_schema: Materialize & test the 5 dimensions + fact_order
#                             via dbt -> DuckDB `dwh` Star Schema
# =============================================================================

import subprocess
from pathlib import Path

from airflow.sdk import dag, task
from pendulum import datetime, duration

# -----------------------------------------------------------------------------
# Directory Paths inside the Astro Docker Container
# -----------------------------------------------------------------------------
INCLUDE_DIR = Path("/usr/local/airflow/include")
PY_SCRIPTS_DIR = INCLUDE_DIR / "py_scripts"
PYSPARK_JOBS_DIR = INCLUDE_DIR / "pyspark_jobs"
DBT_PROJECT_DIR = INCLUDE_DIR / "dbt_project"


def _run_command(cmd: list[str], cwd: Path | None = None) -> None:
    """
    Execute a subprocess command and stream stdout/stderr line-by-line
    so Airflow task logs update in real time without buffering large output in RAM.
    """
    process = subprocess.Popen(
        cmd,
        cwd=str(cwd) if cwd else None,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    assert process.stdout is not None
    for line in process.stdout:
        print(line, end="", flush=True)

    return_code = process.wait()
    if return_code != 0:
        raise subprocess.CalledProcessError(return_code, cmd)


def _run_python_script(script_path: Path, args: list[str] | None = None) -> None:
    """Validate that a Python script exists and run it with unbuffered output (`-u`)."""
    if not script_path.exists():
        raise FileNotFoundError(f"Script not found: {script_path}")

    cmd = ["python", "-u", str(script_path)]
    if args:
        cmd.extend(args)

    _run_command(cmd)


@dag(
    dag_id="ecommerce_etl_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    # Prevent concurrent DuckDB write locks by allowing only 1 active DAG run at a time
    max_active_runs=1,
    default_args={
        "owner": "data-eng",
        "retries": 2,
        "retry_delay": duration(seconds=30),
    },
    tags=["ecommerce", "duckdb", "pyspark", "dbt", "etl"],
)
def ecommerce_etl_pipeline():
    # -------------------------------------------------------------------------
    # Task 1: Raw CSVs -> DuckDB `ods`
    # -------------------------------------------------------------------------
    @task
    def load_to_ods() -> dict:
        """Step 1: Load raw CSV files into DuckDB 'ods' schema as VARCHAR."""
        print("Step 1/2: Loading raw CSV data into DuckDB ODS...")
        _run_python_script(PY_SCRIPTS_DIR / "load_to_ods.py")

        print("Step 2/2: Verifying ODS tables...")
        _run_python_script(PY_SCRIPTS_DIR / "view_ods.py")
        return {"status": "ods_complete"}

    # -------------------------------------------------------------------------
    # Task 2: DuckDB `ods` -> DuckDB `stg` (PySpark)
    # -------------------------------------------------------------------------
    @task
    def transform_to_stg(ods_status: dict) -> dict:
        """Step 2: Clean, type-cast, and deduplicate ODS data into 'stg' using PySpark."""
        if ods_status.get("status") != "ods_complete":
            raise ValueError("ODS load did not complete cleanly.")

        print("Step 1/2: Running PySpark transformation (ods -> stg)...")
        _run_python_script(PYSPARK_JOBS_DIR / "transform_to_stg.py")

        print("Step 2/2: Verifying STG tables...")
        _run_python_script(PY_SCRIPTS_DIR / "view_stg.py")
        return {"status": "stg_complete"}

    # -------------------------------------------------------------------------
    # Task 3: DuckDB `stg` -> DuckDB `dwh` Star Schema (dbt)
    # -------------------------------------------------------------------------
    @task
    def build_dwh_star_schema(stg_status: dict) -> dict:
        """
        Step 3: Run `dbt build` to materialize all 5 dimensions + fact_order
        in the `dwh` schema and execute all 34 primary/foreign-key data tests.
        """
        if stg_status.get("status") != "stg_complete":
            raise ValueError("STG transformation did not complete cleanly.")

        if not DBT_PROJECT_DIR.exists():
            raise FileNotFoundError(f"dbt project directory not found: {DBT_PROJECT_DIR}")

        print("Running dbt build (models + 34 Star Schema data quality tests)...")
        _run_command(
            ["dbt", "build", "--profiles-dir", "."],
            cwd=DBT_PROJECT_DIR,
        )
        print("Step 2/2: Verifying DWH Star Schema tables...")
        _run_python_script(PY_SCRIPTS_DIR / "view_dwh.py")
        return {"status": "dwh_complete"}

    # -------------------------------------------------------------------------
    # TaskFlow Dependency Chain: load_to_ods >> transform_to_stg >> build_dwh_star_schema
    # -------------------------------------------------------------------------
    ods_result = load_to_ods()
    stg_result = transform_to_stg(ods_result)
    build_dwh_star_schema(stg_result)


ecommerce_etl_pipeline()