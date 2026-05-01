from datetime import datetime
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.append("/opt/airflow/scripts")

from zone_map_builder import (
    check_zone_files,
    convert_shapefile_to_geojson,
    aggregate_pickups,
    aggregate_dropoffs,
    enrich_pickup_geojson,
    enrich_dropoff_geojson,
    create_pickups_index,
    create_dropoffs_index,
    load_pickups_index,
    load_dropoffs_index,
    verify_geo_indices,
)

with DAG(
    dag_id="nyc_zone_maps_pipeline",
    start_date=datetime(2026, 4, 1),
    schedule=None,
    catchup=False,
    tags=["ipbd", "airflow", "maps", "geospatial"],
) as dag:

    t1 = PythonOperator(task_id="check_zone_files", python_callable=check_zone_files)
    t2 = PythonOperator(task_id="convert_shapefile_to_geojson", python_callable=convert_shapefile_to_geojson)
    t3 = PythonOperator(task_id="aggregate_pickups", python_callable=aggregate_pickups)
    t4 = PythonOperator(task_id="aggregate_dropoffs", python_callable=aggregate_dropoffs)
    t5 = PythonOperator(task_id="enrich_pickup_geojson", python_callable=enrich_pickup_geojson)
    t6 = PythonOperator(task_id="enrich_dropoff_geojson", python_callable=enrich_dropoff_geojson)
    t7 = PythonOperator(task_id="create_pickups_index", python_callable=create_pickups_index)
    t8 = PythonOperator(task_id="create_dropoffs_index", python_callable=create_dropoffs_index)
    t9 = PythonOperator(task_id="load_pickups_index", python_callable=load_pickups_index)
    t10 = PythonOperator(task_id="load_dropoffs_index", python_callable=load_dropoffs_index)
    t11 = PythonOperator(task_id="verify_geo_indices", python_callable=verify_geo_indices)

    t1 >> t2
    t2 >> [t3, t4]
    t3 >> t5 >> t7 >> t9
    t4 >> t6 >> t8 >> t10
    [t9, t10] >> t11
