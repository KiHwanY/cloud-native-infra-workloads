from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'platform_team',
    'depends_on_past': False,
    'start_date': datetime(2026, 5, 1),
    'retries': 0,
    'retry_delay': timedelta(minutes=1),
}


def dummy_fail():
    print("===== Dummy Fail DAG =====")
    print("이 DAG는 실패 상태 테스트용입니다.")
    raise Exception("의도적으로 발생시킨 더미 실패입니다.")


with DAG(
    dag_id='eluna_dummy_fail_dag2',
    default_args=default_args,
    schedule_interval='0/5 * * * *',
    catchup=False,
    max_active_runs=1,
    tags=['eluna', 'dummy', 'fail'],
) as dag:

    fail_task = PythonOperator(
        task_id='dummy_fail_task',
        python_callable=dummy_fail,
    )