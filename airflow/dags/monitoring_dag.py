# git-sync 반영 테스트
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'platform_team',
    'depends_on_past': False,
    'start_date': datetime(2026, 5, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='eluna_platform_monitoring',
    default_args=default_args,
    schedule_interval='*/10 * * * *',
    catchup=False,
    max_active_runs=1,
    tags=['eluna', 'monitoring'],
) as dag:

    check_worker_system = BashOperator(
        task_id='check_worker_system',
        bash_command="""
        echo "===== Airflow Worker 시스템 상태 조회 ====="
        echo "[현재 시간]"
        date

        echo ""
        echo "[호스트 정보]"
        hostname

        echo ""
        echo "[디스크 사용량]"
        df -h

        echo ""
        echo "[메모리 정보]"
        cat /proc/meminfo | head -10
        """
    )

    check_network_status = BashOperator(
        task_id='check_network_status',
        bash_command="""
        echo "===== 네트워크 상태 조회 ====="

        echo "[DNS 설정]"
        cat /etc/resolv.conf

        echo ""
        echo "[네트워크 인터페이스]"
        ip addr || true

        echo ""
        echo "[서비스 연결 확인]"
        getent hosts kubernetes.default.svc.cluster.local || true
        getent hosts airflow-helm-webserver.airflow.svc.cluster.local || true
        """
    )

    generate_monitoring_report = BashOperator(
        task_id='generate_monitoring_report',
        bash_command="""
        echo "===== ELUNA 플랫폼 모니터링 리포트 ====="
        echo "Airflow Worker 상태: RUNNING"
        echo "스케줄러 기반 모니터링 DAG 실행 완료"
        echo "실행 시간: $(date)"
        echo "결과: SUCCESS"
        """
    )

    check_worker_system >> check_network_status >> generate_monitoring_report