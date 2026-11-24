import os
from datetime import datetime 

from airflow.sdk import DAG, task, literal
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.docker.operators.docker import DockerOperator

from docker.types import Mount 

from dotenv import dotenv_values
env_vars = dotenv_values("/opt/airflow/dags/.env")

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

    @task 
    def allocate_batch_id() -> int:
        postgres = PostgresHook(postgres_conn_id="stalking_db")

        result = postgres.get_first("SELECT nextval('public.batch_id_seq')")
        batch_id = result[0]

        print(f"Allocated batch ID: {batch_id}")

        return batch_id
 
    ingest = DockerOperator(
        task_id="ingest",
        image="ed-pipeline:latest",
        entrypoint=["java"],
        command=[
            "-jar",
            "/opt/app/job.jar",
            "ingest",
            "{{ ti.xcom_pull(task_ids='allocate_batch_id') }}"
        ],
        docker_url="unix://var/run/docker.sock",
        network_mode="eldritch-stalker_default",
        environment={
            "MONGO_PIPELINE_PASSWORD": env_vars.get("MONGO_PIPELINE_PASSWORD"),
            "PIPELINE_PASSWORD": env_vars.get("PIPELINE_PASSWORD"),
            "MQTT_PIPELINE_USR": env_vars.get("MQTT_PIPELINE_USR"),
            "MQTT_PIPELINE_PSWD": env_vars.get("MQTT_PIPELINE_PSWD"),
            "MQTT_CA_CERT": env_vars.get("MQTT_CA_CERT"),
        },
        auto_remove="success",
        mount_tmp_dir=False
    )

    transform = DockerOperator(
            task_id="transform",
            image="ed-pipeline:latest",
            entrypoint=[
                "/opt/spark/bin/spark-submit",
                "--master",
                "local[*]",
                "--driver-memory",
                "2g",
                "--class",
                "dev.eldritchstalker.pipeline.EldritchStalker",
                "/opt/app/job.jar"                
            ],
            command=[
                "transform",
                "{{ ti.xcom_pull(task_ids='allocate_batch_id') }}"
            ],
            docker_url="unix://var/run/docker.sock",
            network_mode="eldritch-stalker_default",
            environment={
                "MONGO_PIPELINE_PASSWORD": env_vars.get("MONGO_PIPELINE_PASSWORD"),
                "PIPELINE_PASSWORD": env_vars.get("PIPELINE_PASSWORD"),
                "MQTT_PIPELINE_USR": env_vars.get("MQTT_PIPELINE_USR"),
                "MQTT_PIPELINE_PSWD": env_vars.get("MQTT_PIPELINE_PSWD"),
                "MQTT_CA_CERT": env_vars.get("MQTT_CA_CERT"),
            },
            auto_remove="success",
            mount_tmp_dir=False
        )

    batch_id = allocate_batch_id()

    batch_id >> ingest >> transform