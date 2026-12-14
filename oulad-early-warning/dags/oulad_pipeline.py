"""Task 4: run the whole pipeline in order, with retries."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

STEPS = ["check_data", "batch_etl", "train_model", "replay", "stream_alerts", "report"]

with DAG(
    dag_id="oulad_early_warning",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2),
                  "execution_timeout": timedelta(hours=1)},
) as dag:
    previous = None
    for step in STEPS:
        task = BashOperator(task_id=step, bash_command=f"python /opt/project/src/{step}.py")
        if previous:
            previous >> task
        previous = task
