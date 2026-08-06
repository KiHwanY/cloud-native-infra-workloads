from datetime import datetime, timedelta
import requests

from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'platform_team',
    'depends_on_past': False,
    'start_date': datetime(2026, 5, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

def bytes_to_mb(size):
    return round(size / 1024 / 1024, 2)

def check_kafka_topics():
    url = "http://kafka.192.168.2.240.sslip.io/api/kafka/topic"

    print("===== Kafka Topic API 조회 =====")

    response = requests.get(url, timeout=10)
    print(f"Status Code : {response.status_code}")

    if response.status_code != 200:
        print("API 호출 실패")
        print(response.text)
        return

    data = response.json()
    topics = data.get("results", [])

    print(f"Total Topic Count : {data.get('total')}")
    print(f"Current Page Topic Count : {len(topics)}")
    print("")

    for topic in topics:
        topic_name = topic.get("name")
        partitions = topic.get("partitions", [])
        replica_count = topic.get("replicaCount")
        isr_count = topic.get("inSyncReplicaCount")
        log_dir_size = topic.get("logDirSize", 0)

        print("================================")
        print(f"Topic Name       : {topic_name}")
        print(f"Partition Count  : {len(partitions)}")
        print(f"Replica Count    : {replica_count}")
        print(f"ISR Count        : {isr_count}")
        print(f"LogDir Size      : {bytes_to_mb(log_dir_size)} MB")

        for partition in partitions:
            leader = partition.get("leader", {})
            print("")
            print(f"  Partition ID   : {partition.get('id')}")
            print(f"  Leader Broker  : {leader.get('id')}")
            print(f"  First Offset   : {partition.get('firstOffset')}")
            print(f"  Last Offset    : {partition.get('lastOffset')}")
            print(f"  Partition Size : {bytes_to_mb(partition.get('logDirSize', 0))} MB")

with DAG(
    dag_id='eluna_kafka_topic_api_monitoring',
    default_args=default_args,
    schedule_interval='*/10 * * * *',
    catchup=False,
    max_active_runs=1,
    tags=['eluna', 'kafka', 'akhq'],
) as dag:

    check_topic_api = PythonOperator(
        task_id='check_kafka_topics',
        python_callable=check_kafka_topics,
    )