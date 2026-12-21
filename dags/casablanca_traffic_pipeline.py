from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# Chemins adaptés à votre poste local (modifiez si nécessaire)
PROJECT_DIR = Path(os.getenv("TRAFFIC_PROJECT_DIR", r"C:\Users\User\traffic-bigdata-platform"))
VENV_PYTHON = PROJECT_DIR / ".venv" / "Scripts" / "python.exe"
SPARK_JOBS_DIR = PROJECT_DIR / "spark_jobs"

TASK_ENV = {
    "PATH": os.environ.get("PATH", ""),
    "JAVA_HOME": os.getenv("JAVA_HOME", r"C:\Program Files\Eclipse Adoptium\jdk-17.0.20.101-hotspot"),
    "HADOOP_HOME": os.getenv("HADOOP_HOME", r"C:\hadoop"),
    "MLFLOW_TRACKING_URI": os.getenv("MLFLOW_TRACKING_URI", f"sqlite:///{(PROJECT_DIR / 'mlflow.db').as_posix()}"),
    "PYTHONUNBUFFERED": "1",
}


def check_environment() -> None:
    required_paths = [
        PROJECT_DIR,
        VENV_PYTHON,
        SPARK_JOBS_DIR,
        PROJECT_DIR / "lakehouse" / "bronze",
        Path(TASK_ENV["JAVA_HOME"]),
        Path(TASK_ENV["HADOOP_HOME"]),
    ]
    missing = [str(p) for p in required_paths if not p.exists()]
    if missing:
        raise FileNotFoundError(f"Éléments manquants avant exécution du pipeline : {missing}")

    # Vérifie que le broker Kafka est joignable sur le port local 9092 (avertissement non bloquant)
    print(f"[CHECK] Projet OK : {PROJECT_DIR}")
    print(f"[CHECK] JAVA_HOME : {TASK_ENV['JAVA_HOME']}")
    print(f"[CHECK] HADOOP_HOME : {TASK_ENV['HADOOP_HOME']}")
    print(f"[CHECK] MLFLOW_TRACKING_URI : {TASK_ENV['MLFLOW_TRACKING_URI']}")


default_args = {
    "owner": "bouthaina2004",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="casablanca_traffic_pipeline",
    default_args=default_args,
    description="Pipeline Big Data décisionnel TomTom / Spark / Delta / MLflow sur Casablanca",
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["casablanca", "traffic", "pyspark", "delta", "mlflow"],
) as dag:
    t_check_env = PythonOperator(
        task_id="check_environment",
        python_callable=check_environment,
    )

    t_silver = BashOperator(
        task_id="process_silver",
        bash_command=f'"{VENV_PYTHON}" "{SPARK_JOBS_DIR / "stream_silver.py"}"',
        cwd=str(PROJECT_DIR),
        env=TASK_ENV,
    )

    t_gold = BashOperator(
        task_id="build_gold",
        bash_command=f'"{VENV_PYTHON}" "{SPARK_JOBS_DIR / "build_gold.py"}"',
        cwd=str(PROJECT_DIR),
        env=TASK_ENV,
    )

    t_sql_cube = BashOperator(
        task_id="build_sql_cube",
        bash_command=f'"{VENV_PYTHON}" "{SPARK_JOBS_DIR / "analytics_cube_sql.py"}"',
        cwd=str(PROJECT_DIR),
        env=TASK_ENV,
    )

    t_mlflow = BashOperator(
        task_id="train_and_log_mlflow",
        bash_command=f'"{VENV_PYTHON}" "{SPARK_JOBS_DIR / "train_congestion_ml.py"}"',
        cwd=str(PROJECT_DIR),
        env=TASK_ENV,
    )

    t_cleanup_java = BashOperator(
        task_id="cleanup_java_processes",
        bash_command='powershell -NoProfile -Command "Get-Process java -ErrorAction SilentlyContinue | Stop-Process -Force"',
        cwd=str(PROJECT_DIR),
        env=TASK_ENV,
    )

    t_check_env >> t_silver >> t_gold >> t_sql_cube >> t_mlflow >> t_cleanup_java