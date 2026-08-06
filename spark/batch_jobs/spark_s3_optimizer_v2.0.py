from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.cncf.kubernetes.sensors.spark_kubernetes import SparkKubernetesSensor

default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': datetime(2026, 7, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=3),
}

with DAG(
    'spark_s3_optimizer_v2.0',
    default_args=default_args,
    schedule='*/30 * * * *',
    catchup=False,
    max_active_runs=1,
    concurrency=1,
    dagrun_timeout=timedelta(minutes=50),
    tags=['optimizer', 's3', 'delta'],
) as dag:

    submit_spark = SparkKubernetesOperator(
        task_id='submit_spark_s3_optimizer',
        namespace='airflow',
        application_file='yaml/spark-s3-optimizer.yaml',
        kubernetes_conn_id='kubernetes_default',
        do_xcom_push=False,
    )

    # sensor_spark = SparkKubernetesSensor(
    #     task_id='submit_spark_s3_optimizer_sensor',
    #     namespace='airflow',
    #     application_name='spark-s3-optimizer',
    #     kubernetes_conn_id='kubernetes_default',
    #     poke_interval=30,
    #     timeout=60 * 45,
    # )
    submit_spark
    # submit_spark >> sensor_spark