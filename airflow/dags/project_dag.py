import os
from airflow.sdk import DAG
from datetime import datetime, timezone
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.airbyte.operators.airbyte import AirbyteTriggerSyncOperator
from airflow.providers.airbyte.sensors.airbyte import AirbyteJobSensor


# Define all the required parameters for the DockerOperator 
# including the env_file parameter
docker_dbt_param = {
    "image": "marketing_analytics",  # Replace with your dbt Docker image
    "api_version": "auto",
    "auto_remove": "success",
    "docker_url": "unix://var/run/docker.sock",
    "network_mode": "bridge",
    "mount_tmp_dir": False,
    "environment": {
        k: v 
        for k, v in os.environ.items() 
        if k.startswith("DATABRRICKS_")
    },
}

with DAG(
    dag_id="marketing_analytics_dbt_dag",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule="@weekly",
    catchup=False,
) as dag:

    activate_airbyte = AirbyteTriggerSyncOperator(
        task_id="trigger_airbyte_sync",
        airbyte_conn_id="airbyte_default",
        connection_id="99a9e627-12c2-4dc2-bfde-e6e19d48e14a",  
        asynchronous=True,
    )

    wait_for_airbyte = AirbyteJobSensor(
        task_id="wait_for_airbyte_sync",
        airbyte_job_id=activate_airbyte.output,
        timeout=3600,  # Adjust the timeout as needed
        poke_interval=60,  # Adjust the poke interval as needed
    )
    

    staging = DockerOperator(
        task_id="staging_marketing",
        command="uv run dbt build --select staging",  
        **docker_dbt_param
    )

    intermediate = DockerOperator(
        task_id="intermediate_marketing",
        command="uv run dbt build --select intermediate",  # Replace with your dbt command
        **docker_dbt_param
    )

    mart = DockerOperator(
        task_id="mart_marketing",
        command="uv run dbt build --select mart",  # Replace with your dbt command
        **docker_dbt_param
    )

    
activate_airbyte >> wait_for_airbyte >> staging >> intermediate >> mart