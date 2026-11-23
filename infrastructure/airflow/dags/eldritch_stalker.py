from datetime import datetime 
from airflow.sdk import DAG, task

with DAG(
    dag_id="eldritch_stalker",
    description="Orchestrates the Eldritch Stalker IoT data pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["eldritch-stalker", "iot"]
) as dag: 

    @task 
    def sanity_check():
        print("Eldritch Stalker connection is alive.")

    sanity_check()