import subprocess
from pathlib import Path

from airflow.sdk import dag, task
from pendulum import datetime

INCLUDE_DIR = Path("/usr/local/airflow/include")
PY_SCRIPTS_DIR = INCLUDE_DIR / "py_scripts"
PYSPARK_JOBS = INCLUDE_DIR / "pyspark_jobs"
DBT_PROJECT_DIR = INCLUDE_DIR / "dbt_project"


def _run_python_script(script_path: Path, args: list[str] | None = None) -> str:
    """Execute a Python or PySpark script inside the Astro container and stream output."""
    cmd = ["python", str(script_path)]
    if args:
        cmd.extend(args)

    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        check=True,
    )
    if result.stdout:
        print(result.stdout)
    if result.stderr:
        print(result.stderr)
    return result.stdout


@dag(
    dag_id="ecommerce_etl_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args={"owner": "data-eng", "retries": 1},
    tags=["ecommerce", "duckdb", "pyspark", "etl"],
)
def ecommerce_etl_pipeline():
    @task
    def load_to_ods():
        """Load raw CSV data into DuckDB ods schema, then confirm and display it."""
        print("Step 1/2: Loading raw CSV data into DuckDB ODS...")
        _run_python_script(PY_SCRIPTS_DIR / "load_to_ods.py")

        print("Step 2/2: Confirming and displaying ODS data...")
        ods_preview = _run_python_script(PY_SCRIPTS_DIR / "view_ods.py")
        return {"ods_preview_logged": bool(ods_preview.strip())}

    @task
    def profile_and_clean(_ods_status: dict):
        """Profile and clean ODS data using PySpark."""
        # Point this to your dedicated PySpark script in include/pyspark_jobs/,
        # e.g., PYSPARK_JOBS / "profile_and_clean_ods.py".
        spark_script = PYSPARK_JOBS / "profile_and_clean_ods.py"

        if spark_script.exists():
            _run_python_script(spark_script)
            return

        # Fallback inline PySpark job if you haven't created profile_and_clean_ods.py yet
        inline_pyspark = """
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("ProfileAndCleanODS")
    .master("local[*]")
    .getOrCreate()
)

try:
    # Example using raw CSVs from include/data/ or exported ODS data;
    # swap with your actual input/output paths or DuckDB JDBC/Parquet bridge.
    df = spark.read.option("header", True).option("inferSchema", True).csv(
        "/usr/local/airflow/include/data/*.csv"
    )

    total_rows = df.count()
    print(f"Profiled row count: {total_rows}")
    df.printSchema()

    # Null profiling per column
    null_exprs = [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]
    df.select(null_exprs).show(truncate=False)

    # Basic cleaning: trim strings, drop exact duplicates, drop fully null rows
    string_cols = [f.name for f in df.schema.fields if f.dataType.simpleString() == "string"]
    cleaned_df = df
    for col_name in string_cols:
        cleaned_df = cleaned_df.withColumn(col_name, F.trim(F.col(col_name)))

    cleaned_df = cleaned_df.dropna(how="all").dropDuplicates()
    print(f"Cleaned row count: {cleaned_df.count()}")

    cleaned_df.write.mode("overwrite").parquet(
        "/usr/local/airflow/include/data/cleaned_ods_parquet"
    )
finally:
    spark.stop()
"""
        result = subprocess.run(
            ["python", "-c", inline_pyspark],
            capture_output=True,
            text=True,
            check=True,
        )
        if result.stdout:
            print(result.stdout)
        if result.stderr:
            print(result.stderr)

    # Explicit task flow ordering
    load_to_ods() >> profile_and_clean()


ecommerce_etl_pipeline()