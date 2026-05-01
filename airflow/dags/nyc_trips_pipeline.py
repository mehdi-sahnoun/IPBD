from datetime import datetime
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.append("/opt/airflow/scripts")

from opensearch_loader import (
    check_raw_files,
    prepare_ndjson,
    create_index,
    bulk_index,
    verify_index,
)

with DAG(
    dag_id="nyc_trips_to_opensearch",
    start_date=datetime(2026, 4, 1),
    schedule=None,
    catchup=False,
    tags=["ipbd", "airflow", "opensearch"],
) as dag:

    task_check_raw = PythonOperator(
        task_id="check_raw_files",
        python_callable=check_raw_files,
    )

    task_prepare = PythonOperator(
        task_id="prepare_ndjson",
        python_callable=prepare_ndjson,
        op_kwargs={"limit_per_file": 200000},
    )

    task_create_index = PythonOperator(
        task_id="create_opensearch_index",
        python_callable=create_index,
    )

    task_bulk_index = PythonOperator(
        task_id="bulk_index_to_opensearch",
        python_callable=bulk_index,
        op_kwargs={"batch_size": 2000},
    )

    task_verify = PythonOperator(
        task_id="verify_index_count",
        python_callable=verify_index,
    )

    task_check_raw >> task_prepare >> task_create_index >> task_bulk_index >> task_verify
