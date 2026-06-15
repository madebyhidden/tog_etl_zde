import datetime
from airflow import DAG
from airflow.utils.trigger_rule import TriggerRule
from airflow.providers.yandex.operators.yandexcloud_dataproc import (
    DataprocCreateClusterOperator,
    DataprocCreatePysparkJobOperator,
    DataprocDeleteClusterOperator,
)

FOLDER_ID = "b1gu9tlinbd0vtqfkn27"
SUBNET_ID = "e2lbeciu0svcn28l6sb7" 
SERVICE_ACCOUNT_ID = "ajeevqlf1odqi7nus4o0"
BUCKET_NAME = "my-etl-bucket"


SSH_PUBLIC_KEY = ["ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAID2WoMvyG7wo07+ObbmOpjJRmmUV3bXNZgKoLaPUtD9O Gitlab SSH Key"] 

default_args = {
    'owner': 'student',
    'start_date': datetime.datetime(2026, 1, 1),
}

with DAG(
    dag_id='dataproc_automation_workflow',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
) as dag:


    create_cluster = DataprocCreateClusterOperator(
        task_id='create_cluster',
        folder_id=FOLDER_ID,
        cluster_name='temp-dataproc-cluster',
        subnet_id=SUBNET_ID,
        service_account_id=SERVICE_ACCOUNT_ID,
        s3_bucket=BUCKET_NAME,
        cluster_image_version='2.0',
        ssh_public_keys=SSH_PUBLIC_KEY, 
        services=['HDFS', 'YARN', 'SPARK'],
        masternode_resource_preset='s3-c2-m8',
        masternode_disk_size=40,
        datanode_count=1, 
    )

  
    run_pyspark_job = DataprocCreatePysparkJobOperator(
        task_id='run_pyspark_job',
        cluster_id="{{ task_instance.xcom_pull(task_ids='create_cluster', key='cluster_id') }}",
        main_python_file_uri=f's3a://{BUCKET_NAME}/scripts/process_applications.py',
        args=[
            f's3a://{BUCKET_NAME}/raw/applications.csv',
            f's3a://{BUCKET_NAME}/processed/applications_parquet'
        ],
    )

    delete_cluster = DataprocDeleteClusterOperator(
        task_id='delete_cluster',
        cluster_id="{{ task_instance.xcom_pull(task_ids='create_cluster', key='cluster_id') }}",
        trigger_rule=TriggerRule.ALL_DONE,
    )

    create_cluster >> run_pyspark_job >> delete_cluster