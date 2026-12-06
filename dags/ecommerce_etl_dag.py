import subprocess
from pathlib import Path

from airflow.sdk import dag, task
from pendulum import datetime, duration

INCLUDE_DIR = Path("/usr/local/airflow/include")
PY_SCRIPTS_DIR = INCLUDE_DIR / "py_scripts"
PYSPARK_JOBS_DIR = INCLUDE_DIR / "pyspark_jobs"
DBT_PROJECT_DIR = INCLUDE_DIR / "dbt_project"


def _run_python_script(script_path: Path, args: list[str] | None = None) -> None:
    """Stream Python/PySpark output line-by-line so logs appear live and don't buffer in RAM."""
    if not script_path.exists():
        raise FileNotFoundError(f"Script not found: {script_path}")

    cmd = ["python", "-u", str(script_path)]
    if args:
        cmd.extend(args)

    process = subprocess.Popen(
        cmd,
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


@dag(
    dag_id="ecommerce_etl_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-eng",
        "retries": 2,
        "retry_delay": duration(seconds=30),
    },
    tags=["ecommerce", "duckdb", "pyspark", "etl"],
)
def ecommerce_etl_pipeline():
    @task
    def load_to_ods() -> dict:
        """Step 1: Load raw CSV files into DuckDB 'ods' schema as VARCHAR."""
        print("Step 1/2: Loading raw CSV data into DuckDB ODS...")
        _run_python_script(PY_SCRIPTS_DIR / "load_to_ods.py")

        print("Step 2/2: Verifying ODS tables...")
        _run_python_script(PY_SCRIPTS_DIR / "view_ods.py")
        return {"status": "ods_complete"}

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

    # Proper TaskFlow dependency wiring
    ods_result = load_to_ods()
    transform_to_stg(ods_result)


ecommerce_etl_pipeline()