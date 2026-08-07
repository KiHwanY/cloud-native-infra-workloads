import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.cncf.kubernetes.sensors.spark_kubernetes import SparkKubernetesSensor

INTERVAL_MINUTES = 5

default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': datetime(2026, 2, 23),
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

with DAG(
    'spark_s3_daily_job_v2.4',
    default_args=default_args,
    schedule=f'*/{INTERVAL_MINUTES} * * * *', # N분 주기로 스케줄링
    catchup=False,
    max_active_runs=1,
    concurrency=1,
    dagrun_timeout=timedelta(minutes=30),
    tags=['spark', 'ceph'],
) as dag:
    
    
    # (K8s에 YAML 서류 제출 (스파크 작업 하라우)
    submit_spark = SparkKubernetesOperator(
        task_id='submit_spark_s3_job',
        namespace='airflow',
        # yaml 폴더의 가리킴 (새로 생성된 spark파드의 작업지시서 ?)
        application_file='yaml/spark-s3-reader.yaml', 
        kubernetes_conn_id='kubernetes_default',
        do_xcom_push=False,
        # N분 단위로 dag 실행
        params={
            'interval_min': INTERVAL_MINUTES
        }
    )