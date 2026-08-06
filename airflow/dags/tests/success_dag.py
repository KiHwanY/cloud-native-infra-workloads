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


def dummy_success():
    print("===== Dummy Success DAG =====")
    print("이 DAG는 성공 상태 테스트용입니다.")
    print("정상적으로 작업이 완료되었습니다.")


with DAG(
    dag_id='eluna_dummy_success_dag',
    default_args=default_args,
     schedule_interval='0 */2 * * *',
    catchup=False,
    max_active_runs=1,
    tags=['eluna', 'dummy', 'success'],
) as dag:

    success_task = PythonOperator(
        task_id='dummy_success_task',
        python_callable=dummy_success,
    )