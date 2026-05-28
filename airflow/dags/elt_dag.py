from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount
#from airflow.utils.dates import days_ago
from airflow.providers.http.operators.http import SimpleHttpOperator
import json
#from airflow.providers.airbyte.operators.airbyte import AirbyteTriggerSyncOperator 
#import subprocess
from airflow.operators.python import PythonOperator 
import time

CONN_ID = '851d8f68-cf3f-428b-8aa0-80e0959943de'

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
}

dag = DAG(
    'elt_and_dbt',
    default_args=default_args,
    description='An ELT workflow with dbt',
    start_date=datetime(2026, 1, 5),
    catchup=False,
)

#t1 = AirbyteTriggerSyncOperator(
#    task_id="airbyte_postgres_postgres",
#    airbyte_conn_id='airbyte',
#    connection_id=CONN_ID,
#    asynchronous=False,
#    timeout=3600,
#    wait_seconds=3,
#    dag=dag
#)

t1 = SimpleHttpOperator(
    task_id="airbyte_postgres_postgres",
    http_conn_id="airbyte",
    endpoint="api/v1/connections/sync",
    method="POST",
    headers={"Content-Type": "application/json"},
    data=json.dumps({
        "connectionId": CONN_ID
    }),
    log_response=True,
    response_check=lambda response: response.status_code in [200, 409],
    retries=5,
    retry_delay=timedelta(seconds=30),
    dag=dag
)


t2 = DockerOperator(
    task_id="dbt_run",
    image='ghcr.io/dbt-labs/dbt-postgres:1.4.7',
    command=[
        "run",
        "--profiles-dir",
        "/root/.dbt",
        "--project-dir",
        "/dbt",
    ],
    auto_remove=True,
    mount_tmp_dir=False,
    docker_url="unix://var/run/docker.sock",
    network_mode="bridge",
    mounts=[
        Mount(source='C:/Users/Keith Ivan/elt/custom_postgres',
            target='/dbt', type='bind'),
        Mount(source='C:/Users/Keith Ivan/.dbt',
            target='/root/.dbt', type='bind'),
    ],
    dag=dag
)

wait_for_airbyte = PythonOperator( 
    task_id="wait_for_airbyte",
    python_callable=lambda: time.sleep(120),
    dag=dag
)

t1 >> wait_for_airbyte >> t2