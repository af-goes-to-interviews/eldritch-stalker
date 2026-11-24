import os
from datetime import datetime 
from datetime import timedelta

from airflow.sdk import DAG, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

with DAG(
    dag_id="eldritch_stalker",
    description="Orchestrates the Eldritch Stalker IoT data pipeline",
    start_date=datetime(2026, 1, 1), 
    schedule="*/3 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["eldritch-stalker", "iot"],
    default_args={"retries": 2, "retry_delay": timedelta(seconds=90), "execution_timeout": timedelta(minutes=7)}
) as dag: 

    required_secrets = [
        "MONGO_PIPELINE_PASSWORD", "PIPELINE_PASSWORD", "MQTT_PIPELINE_USR", "MQTT_PIPELINE_PSWD"
    ]
    secrets = {k: os.environ[k] for k in required_secrets}
    required_non_secrets = [
        "MQTT_CA_CERT_PATH"
    ]
    non_secrets = {k: os.environ[k] for k in required_non_secrets}

    @task(execution_timeout=timedelta(minutes=1)) 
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
        private_environment=secrets,
        environment=non_secrets,
        auto_remove="success",
        mount_tmp_dir=False,
        execution_timeout=timedelta(minutes=2)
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
        private_environment=secrets,
        environment=non_secrets,
        auto_remove="success",
        mount_tmp_dir=False,
        execution_timeout=timedelta(minutes=2.5)
    )

    refresh_anomalies = SQLExecuteQueryOperator(
        task_id="refresh_anomalies",
        conn_id="stalking_db",
        sql="""
            SELECT gold.refresh_anomaly_episodes(
                {{ ti.xcom_pull(task_ids='allocate_batch_id') }}
            );            
            """,
        execution_timeout=timedelta(minutes=1)
    )

    batch_id = allocate_batch_id()

    batch_id >> ingest >> transform >> refresh_anomalies