import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator

default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': datetime(2026, 2, 23),
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

# 1. API로 넘겨받은 파라미터를 확인하는 파이썬 함수
def print_received_params(**kwargs):
    # API 페이로드(conf)에서 파라미터 추출
    # API 요청 시 {"conf": {"dataSet_id": "...", "file_id": "..."}} 형태로 들어와야 함
    dag_run_conf = kwargs['dag_run'].conf or {}
    
    dataset_id = dag_run_conf.get('dataSet_id', 'Not Provided')
    file_id = dag_run_conf.get('file_id', 'Not Provided')

with DAG(
    'aggregate_dataset_column',
    default_args=default_args,
    schedule=None,
    catchup=False,
    max_active_runs=10,
    dagrun_timeout=timedelta(minutes=30),
    tags=['spark', 'ceph', 'trigger'],
) as dag:

    # Task 1: 파라미터 확인용 로그 출력
    check_params_task = PythonOperator(
        task_id='check_received_params',
        python_callable=print_received_params,
    )

    # Task 2: K8s에 YAML 서류 제출 (스파크 작업 지시)
    submit_spark = SparkKubernetesOperator(
        task_id='submit_spark_s3_job',
        namespace='airflow',
        application_file='yaml/spark-aggregate-dataset.yaml', 
        kubernetes_conn_id='kubernetes_default',
        do_xcom_push=False,
    )

    # 파이프라인 흐름 정의
    check_params_task >> submit_spark