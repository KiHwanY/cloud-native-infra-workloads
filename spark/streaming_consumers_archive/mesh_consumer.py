#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Eluna Kafka Consumer → Ceph Object Storage (mesh-bucket)
Spark Structured Streaming 기반

소비 토픽 : traffic-topic
저장 버킷 : s3a://mesh-bucket/

저장 구조:
s3a://mesh-bucket/
├── meta/     # 데이터셋/파일 메타 + 상태 변경 이력 (Delta Append-Only)
└── data/     # 실제 row 데이터 (Delta append)
"""

import argparse
import json
import os
import sys
from datetime import datetime

import urllib.request
import urllib.error
import base64

print("========== PYTHON INFO ==========")
print("executable =", sys.executable)
print("sys.path =")
for p in sys.path:
    print(" ", p)
print("=================================")

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    from_utc_timestamp,
    lit,
    udf,
    when,
    current_timestamp
)
from pyspark.sql.types import StringType, StructType, StructField, TimestampType
from delta.tables import DeltaTable

# =========================================================
# 기본 설정
# =========================================================

DEFAULT_BOOTSTRAP_SERVERS = os.environ.get(
    "ELUNA_KAFKA_BOOTSTRAP_SERVERS",
    "kafka-cluster-a-kafka-bootstrap.kafka.svc.cluster.local:9092",
)

DEFAULT_TOPIC_NAME = os.environ.get("ELUNA_KAFKA_TOPIC", "traffic-topic")
DEFAULT_GROUP_ID = os.environ.get("ELUNA_KAFKA_GROUP_ID", "eluna-mesh-consumer-group")

DEFAULT_META_PATH = os.environ.get("ELUNA_MESH_META_PATH", "s3a://mesh-bucket/meta/")
DEFAULT_DATA_PATH = os.environ.get("ELUNA_MESH_DATA_PATH", "s3a://mesh-bucket/data/")

DEFAULT_META_CHECKPOINT_PATH = os.environ.get(
    "ELUNA_MESH_META_CHECKPOINT_PATH",
    "s3a://mesh-bucket/checkpoints/meta/",
)


# =========================================================
# SparkSession 생성
# =========================================================
def create_spark_session(app_name: str) -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # 오픈소스 Delta Lake 동시 append 성능 안정화 옵션
        .config("spark.databricks.delta.properties.defaults.autoOptimize.optimizeWrite", "true")
        # [방법 2] 여러 메타 스트림 동시 쓰기 시 경합(ProtocolChanged) 완화용 자동 재시도 설정
        .config("spark.databricks.delta.maxCommitAttempts", "30")
        .getOrCreate()
    )


# =========================================================
# Kafka Header / JSON 파싱 UDF
# =========================================================
def make_header_udf(header_key: str):
    def extract(headers):
        if not headers:
            return None
        for h in headers:
            if h["key"] == header_key:
                try:
                    return h["value"].decode("utf-8")
                except Exception:
                    return None
        return None
    return udf(extract, StringType())


def make_value_udf(field: str):
    def extract(value_str):
        try:
            obj = json.loads(value_str or "{}")
            return str(obj.get(field) or "")
        except Exception:
            return None
    return udf(extract, StringType())


@udf(StringType())
def extract_columns_udf(value_str: str) -> str:
    try:
        obj = json.loads(value_str or "{}")
        columns = obj.get("schema_policy", {}).get("columns", [])
        if columns:
            return json.dumps(columns, ensure_ascii=False)
    except Exception:
        pass
    return None


# =========================================================
# Kafka → record_type별 DataFrame 분리 (Header 기반 원본 로직 복구)
# =========================================================
def build_mesh_df(kafka_df: DataFrame):
    get_record_type       = make_header_udf("record_type")
    get_dataset_id        = make_header_udf("dataSet_id")
    get_file_id           = make_header_udf("file_id")
    get_row_no            = make_header_udf("row_no")
    get_resource_type     = make_header_udf("resource_type")
    get_table_name        = make_header_udf("table_name")
    get_dataset_ingest_id = make_header_udf("dataset_ingest_id")
    get_status            = make_header_udf("status")

    get_dataset_name              = make_value_udf("dataSet_name")
    get_file_name                 = make_value_udf("file_name")
    get_file_type                 = make_value_udf("file_type")
    get_first_reg_dt              = make_value_udf("first_reg_dt")
    get_file_size_bytes           = make_value_udf("file_size_bytes")
    get_column_count              = make_value_udf("column_count")
    get_user_id                   = make_value_udf("id")
    get_username                  = make_value_udf("username")
    get_total_files               = make_value_udf("total_files")
    get_total_file_size_bytes     = make_value_udf("total_file_size_bytes")
    get_started_at                = make_value_udf("started_at")
    get_total_row_count           = make_value_udf("total_row_count")
    get_ack_success               = make_value_udf("ack_success")
    get_ack_failed                = make_value_udf("ack_failed")
    get_send_failed               = make_value_udf("send_failed")
    get_skipped_empty_lines       = make_value_udf("skipped_empty_lines")
    get_completed_at              = make_value_udf("completed_at")
    get_total_data_row_sent_count = make_value_udf("total_data_row_sent_count")
    get_total_ack_success         = make_value_udf("total_ack_success")
    get_total_ack_failed          = make_value_udf("total_ack_failed")
    get_total_send_failed         = make_value_udf("total_send_failed")
    get_total_skipped             = make_value_udf("total_skipped_empty_lines")

    base_df = (
        kafka_df
        .select(
            col("value").cast("string").alias("raw_value"),
            col("headers"),
        )
        .withColumn("record_type",       get_record_type(col("headers")))
        .withColumn("dataSet_id",        get_dataset_id(col("headers")))
        .withColumn("file_id",           get_file_id(col("headers")))
        .withColumn("row_no",            get_row_no(col("headers")))
        .withColumn("resource_type",     get_resource_type(col("headers")))
        .withColumn("table_name",        get_table_name(col("headers")))
        .withColumn("dataset_ingest_id", get_dataset_ingest_id(col("headers")))
        .withColumn("status",            get_status(col("headers")))
        .drop("headers")
    )

    # DATASET_STARTED
    dataset_started_df = (
        base_df
        .filter(col("record_type") == "DATASET_STARTED")
        .withColumn("dataSet_name",           get_dataset_name(col("raw_value")))
        .withColumn("user_id",                get_user_id(col("raw_value")))
        .withColumn("username",               get_username(col("raw_value")))
        .withColumn("total_files",            get_total_files(col("raw_value")))
        .withColumn("total_file_size_bytes",  get_total_file_size_bytes(col("raw_value")))
        .withColumn("started_at",
                    from_utc_timestamp(get_started_at(col("raw_value")), "Asia/Seoul").cast("string")
                    )
        .withColumn("dataset_status", lit("LOADING"))
        .withColumn("dataset_completed_at",        lit(None).cast("string"))
        .withColumn("total_data_row_sent_count",   lit(None).cast("string"))
        .withColumn("total_ack_success",           lit(None).cast("string"))
        .withColumn("total_ack_failed",            lit(None).cast("string"))
        .withColumn("total_send_failed",           lit(None).cast("string"))
        .withColumn("total_skipped_empty_lines",   lit(None).cast("string"))
        .withColumn("file_id",                     lit(None).cast("string"))
        .withColumn("file_name",                   lit(None).cast("string"))
        .withColumn("file_type",                   lit(None).cast("string"))
        .withColumn("file_size_bytes",             lit(None).cast("string"))
        .withColumn("column_count",                lit(None).cast("string"))
        .withColumn("schema_columns",              lit(None).cast("string"))
        .withColumn("first_reg_dt",                lit(None).cast("string"))
        .withColumn("file_status",                 lit(None).cast("string"))
        .withColumn("total_row_count",             lit(None).cast("string"))
        .withColumn("ack_success",                 lit(None).cast("string"))
        .withColumn("ack_failed",                  lit(None).cast("string"))
        .withColumn("send_failed",                 lit(None).cast("string"))
        .withColumn("skipped_empty_lines",         lit(None).cast("string"))
        .withColumn("file_completed_at",           lit(None).cast("string"))
    )

    # FILE_METADATA
    file_metadata_df = (
        base_df
        .filter(col("record_type") == "FILE_METADATA")
        .withColumn("dataSet_name",     get_dataset_name(col("raw_value")))
        .withColumn("user_id",          get_user_id(col("raw_value")))
        .withColumn("username",         get_username(col("raw_value")))
        .withColumn("file_name",
                    when(col("resource_type") == "DB", lit(""))
                    .otherwise(get_file_name(col("raw_value")))
                    )
        .withColumn("file_type",        get_file_type(col("raw_value")))
        .withColumn("first_reg_dt",
                    from_utc_timestamp(get_first_reg_dt(col("raw_value")), "Asia/Seoul").cast("string")
                    )
        .withColumn("file_size_bytes",  get_file_size_bytes(col("raw_value")))
        .withColumn("column_count",     get_column_count(col("raw_value")))
        .withColumn("schema_columns",   extract_columns_udf(col("raw_value")))
        .withColumn("file_status",      lit("REGISTERED"))
        .withColumn("dataset_status",              lit(None).cast("string"))
        .withColumn("total_files",                 lit(None).cast("string"))
        .withColumn("total_file_size_bytes",       lit(None).cast("string"))
        .withColumn("started_at",                  lit(None).cast("string"))
        .withColumn("dataset_completed_at",        lit(None).cast("string"))
        .withColumn("total_data_row_sent_count",   lit(None).cast("string"))
        .withColumn("total_ack_success",           lit(None).cast("string"))
        .withColumn("total_ack_failed",            lit(None).cast("string"))
        .withColumn("total_send_failed",           lit(None).cast("string"))
        .withColumn("total_skipped_empty_lines",   lit(None).cast("string"))
        .withColumn("total_row_count",             lit(None).cast("string"))
        .withColumn("ack_success",                 lit(None).cast("string"))
        .withColumn("ack_failed",                  lit(None).cast("string"))
        .withColumn("send_failed",                 lit(None).cast("string"))
        .withColumn("skipped_empty_lines",         lit(None).cast("string"))
        .withColumn("file_completed_at",           lit(None).cast("string"))
    )

    # DATA_ROW
    data_row_df = (
        base_df
        .filter(col("record_type") == "DATA_ROW")
        .select(
            "dataset_ingest_id", # 유진동기화를 위해 필수로 포함
            "dataSet_id",
            "file_id",
            col("row_no"),
            col("raw_value").alias("content"),
            "resource_type",
            "table_name",
        )
    )

    # FILE_COMPLETED
    file_completed_df = (
        base_df
        .filter(col("record_type") == "FILE_COMPLETED")
        .withColumn("total_row_count",     get_total_row_count(col("raw_value")))
        .withColumn("ack_success",         get_ack_success(col("raw_value")))
        .withColumn("ack_failed",          get_ack_failed(col("raw_value")))
        .withColumn("send_failed",         get_send_failed(col("raw_value")))
        .withColumn("skipped_empty_lines", get_skipped_empty_lines(col("raw_value")))
        .withColumn("file_completed_at",
                    from_utc_timestamp(get_completed_at(col("raw_value")), "Asia/Seoul").cast("string")
                    )
        .withColumn("file_status", col("status"))
        .withColumn("dataSet_name",                lit(None).cast("string"))
        .withColumn("user_id",                     lit(None).cast("string"))
        .withColumn("username",                    lit(None).cast("string"))
        .withColumn("dataset_status",              lit(None).cast("string"))
        .withColumn("total_files",                 lit(None).cast("string"))
        .withColumn("total_file_size_bytes",       lit(None).cast("string"))
        .withColumn("started_at",                  lit(None).cast("string"))
        .withColumn("dataset_completed_at",        lit(None).cast("string"))
        .withColumn("total_data_row_sent_count",   lit(None).cast("string"))
        .withColumn("total_ack_success",           lit(None).cast("string"))
        .withColumn("total_ack_failed",            lit(None).cast("string"))
        .withColumn("total_send_failed",           lit(None).cast("string"))
        .withColumn("total_skipped_empty_lines",   lit(None).cast("string"))
        .withColumn("file_name",                   lit(None).cast("string"))
        .withColumn("file_type",                   lit(None).cast("string"))
        .withColumn("file_size_bytes",             lit(None).cast("string"))
        .withColumn("column_count",                lit(None).cast("string"))
        .withColumn("schema_columns",              lit(None).cast("string"))
        .withColumn("first_reg_dt",                lit(None).cast("string"))
    )

    # DATASET_COMPLETED
    dataset_completed_df = (
        base_df
        .filter(col("record_type") == "DATASET_COMPLETED")
        .withColumn("total_data_row_sent_count", get_total_data_row_sent_count(col("raw_value")))
        .withColumn("total_ack_success",         get_total_ack_success(col("raw_value")))
        .withColumn("total_ack_failed",          get_total_ack_failed(col("raw_value")))
        .withColumn("total_send_failed",         get_total_send_failed(col("raw_value")))
        .withColumn("total_skipped_empty_lines", get_total_skipped(col("raw_value")))
        .withColumn("dataset_completed_at",
                    from_utc_timestamp(get_completed_at(col("raw_value")), "Asia/Seoul").cast("string")
                    )
        .withColumn("dataset_status", col("status"))
        .withColumn("dataSet_name",                lit(None).cast("string"))
        .withColumn("user_id",                     lit(None).cast("string"))
        .withColumn("username",                    lit(None).cast("string"))
        .withColumn("total_files",                 lit(None).cast("string"))
        .withColumn("total_file_size_bytes",       lit(None).cast("string"))
        .withColumn("started_at",                  lit(None).cast("string"))
        .withColumn("file_id",                     lit(None).cast("string"))
        .withColumn("file_name",                   lit(None).cast("string"))
        .withColumn("file_type",                   lit(None).cast("string"))
        .withColumn("file_size_bytes",             lit(None).cast("string"))
        .withColumn("column_count",                lit(None).cast("string"))
        .withColumn("schema_columns",              lit(None).cast("string"))
        .withColumn("first_reg_dt",                lit(None).cast("string"))
        .withColumn("file_status",                 lit(None).cast("string"))
        .withColumn("total_row_count",             lit(None).cast("string"))
        .withColumn("ack_success",                 lit(None).cast("string"))
        .withColumn("ack_failed",                  lit(None).cast("string"))
        .withColumn("send_failed",                 lit(None).cast("string"))
        .withColumn("skipped_empty_lines",         lit(None).cast("string"))
        .withColumn("file_completed_at",           lit(None).cast("string"))
    )

    meta_columns = [
        "record_type", "dataset_ingest_id", "dataSet_id", "dataSet_name",
        "resource_type", "user_id", "username",
        "dataset_status", "total_files", "total_file_size_bytes", "started_at",
        "dataset_completed_at", "total_data_row_sent_count",
        "total_ack_success", "total_ack_failed", "total_send_failed",
        "total_skipped_empty_lines",
        "file_id", "file_name", "file_type", "table_name",
        "file_size_bytes", "column_count", "schema_columns", "first_reg_dt",
        "file_status", "total_row_count", "ack_success", "ack_failed",
        "send_failed", "skipped_empty_lines", "file_completed_at"
    ]

    return (
        dataset_started_df.withColumn("processed_at", current_timestamp()).select(*meta_columns, "processed_at"),
        file_metadata_df.withColumn("processed_at", current_timestamp()).select(*meta_columns, "processed_at"),
        data_row_df,
        file_completed_df.withColumn("processed_at", current_timestamp()).select(*meta_columns, "processed_at"),
        dataset_completed_df.withColumn("processed_at", current_timestamp()).select(*meta_columns, "processed_at"),
    )


# =========================================================
# 공통 Append-Only Writer 함수
# =========================================================
def write_meta_append_batch(batch_df: DataFrame, batch_id: int, topic_type: str, args: argparse.Namespace) -> None:
    batch_df.persist()
    try:
        row_count = batch_df.count()
        print(f"[{topic_type} Batch {batch_id}] 수신 데이터 건수 = {row_count}")
        if row_count == 0:
            return

        (
            batch_df.write
            .format(args.output_format)
            .mode("append")
            .option("mergeSchema", "true")
            .save(args.meta_path)
        )
        print(f"[{topic_type} Batch {batch_id}] Append 완료.")
        
        # 파일 업로드 완료시, 해당 파일에 대한 컬럼별 데이터 집계 DAG Trigger
        print(f"[디버그 {topic_type}]")
        if topic_type == "FILE_COMPLETED":
            # dataframe 안에서 추출
            completed_files = batch_df.select("dataSet_id", "file_id").collect()
            
            airflow_url = "http://airflow.192.168.2.240.sslip.io/api/v1/dags/aggregate_dataset_column/dagRuns"
            
            # --- 인증 정보 세팅 (Basic Auth) ---
            username = "admin"
            password = "secure123!"
            auth_str = f"{username}:{password}"
            b64_auth_str = base64.b64encode(auth_str.encode('utf-8')).decode('utf-8')
            # -----------------------------------
            
            for row in completed_files:
                d_id = row["dataSet_id"]
                f_id = row["file_id"]
                
                # Airflow로 넘겨줄 페이로드(파라미터) 구성
                payload = {
                    "conf": {
                        "dataSet_id": d_id,
                        "file_id": f_id
                    }
                }
                
                # json 문자열로 변환 후 byte로 인코딩
                data = json.dumps(payload).encode('utf-8')
                
                # 요청(Request) 객체 생성
                req = urllib.request.Request(airflow_url, data=data, method='POST')
                req.add_header('Content-Type', 'application/json')
                req.add_header('Authorization', f'Basic {b64_auth_str}')
                
                try:
                    # 실제 API 호출
                    with urllib.request.urlopen(req) as response:
                        if response.status == 200:
                            print(f"[Airflow Trigger] 파일 집계 요청 성공: file_id={f_id}")
                        else:
                            print(f"[Airflow Trigger Fail] HTTP {response.status}")
                            
                except urllib.error.HTTPError as e:
                    print(f"[Airflow Trigger Fail] HTTP 에러: {e.code} - {e.reason}")
                except urllib.error.URLError as e:
                    print(f"Airflow API 연결 실패: {e.reason}")
                except Exception as e:
                    print(f"Airflow API 호출 중 알 수 없는 에러: {e}")
    finally:
        batch_df.unpersist()


def write_data_row_batch(batch_df: DataFrame, batch_id: int, args: argparse.Namespace) -> None:
    batch_df.persist()
    try:
        row_count = batch_df.count()
        print(f"[Data Row Batch {batch_id}] 건수 = {row_count}")
        if row_count == 0:
            return

        (
            batch_df.write
            .format(args.output_format)
            .mode("append")
            .option("mergeSchema", "true")
            .save(args.data_path)
        )
        print(f"[Data Row Batch {batch_id}] 데이터 적재 완료.")
    finally:
        batch_df.unpersist()


# =========================================================
# Argument & Main
# =========================================================
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Kafka traffic-topic → Ceph mesh-bucket Spark Streaming Consumer (Append-Only)"
    )
    parser.add_argument("--bootstrap-servers",              default=DEFAULT_BOOTSTRAP_SERVERS)
    parser.add_argument("--topic",                          default=DEFAULT_TOPIC_NAME)
    parser.add_argument("--group-id",                       default=DEFAULT_GROUP_ID)
    parser.add_argument("--meta-path",                      default=DEFAULT_META_PATH)
    parser.add_argument("--data-path",                      default=DEFAULT_DATA_PATH)
    parser.add_argument("--meta-checkpoint-path",           default=DEFAULT_META_CHECKPOINT_PATH)
    parser.add_argument("--dataset-started-checkpoint-path",
                        default=DEFAULT_META_CHECKPOINT_PATH.replace("meta", "dataset_started"))
    parser.add_argument("--file-metadata-checkpoint-path",
                        default=DEFAULT_META_CHECKPOINT_PATH.replace("meta", "file_metadata"))
    parser.add_argument("--data-checkpoint-path",
                        default=DEFAULT_META_CHECKPOINT_PATH.replace("meta", "data_row"))
    parser.add_argument("--file-completed-checkpoint-path",
                        default=DEFAULT_META_CHECKPOINT_PATH.replace("meta", "file_completed"))
    parser.add_argument("--dataset-completed-checkpoint-path",
                        default=DEFAULT_META_CHECKPOINT_PATH.replace("meta", "dataset_completed"))
    parser.add_argument("--output-format",                  default="delta")
    parser.add_argument("--starting-offsets",               default="latest")
    parser.add_argument("--processing-time",                default="30 seconds")
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    spark = create_spark_session("eluna-mesh-kafka-consumer")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "4")

    print("===============================================")
    print("Eluna Mesh Kafka Consumer Started (Append-Only)")
    print(f"meta_path                   = {args.meta_path}")
    print(f"data_path                   = {args.data_path}")
    print("===============================================")

    # -------------------------------------------------------------
    # [방법 1] meta 테이블 사전 물리 초기화 로직 유지
    # -------------------------------------------------------------
    try:
        DeltaTable.forPath(spark, args.meta_path)
        print(f"[Initialize] meta Delta table already exists at {args.meta_path}")
    except Exception:
        print(f"[Initialize] meta Delta table not found. Forcing physical creation...")
        meta_columns = [
            "record_type", "dataset_ingest_id", "dataSet_id", "dataSet_name",
            "resource_type", "user_id", "username", "dataset_status", 
            "total_files", "total_file_size_bytes", "started_at", "dataset_completed_at", 
            "total_data_row_sent_count", "total_ack_success", "total_ack_failed", 
            "total_send_failed", "total_skipped_empty_lines", "file_id", "file_name", 
            "file_type", "table_name", "file_size_bytes", "column_count", "schema_columns", 
            "first_reg_dt", "file_status", "total_row_count", "ack_success", "ack_failed", 
            "send_failed", "skipped_empty_lines", "file_completed_at", "processed_at"
        ]
        fields = [StructField(c, TimestampType() if c == "processed_at" else StringType(), True) for c in meta_columns]
        schema = StructType(fields)
        
        dummy_row = {c: "INIT_DUMMY" for c in meta_columns}
        dummy_row["processed_at"] = datetime.now()
        dummy_df = spark.createDataFrame([dummy_row], schema)
        
        dummy_df.write.format("delta").mode("overwrite").save(args.meta_path)
        dt = DeltaTable.forPath(spark, args.meta_path)
        dt.delete("record_type = 'INIT_DUMMY'")
        print("[Initialize] meta Delta table successfully initialized and cleared.")
    # -------------------------------------------------------------

    (
        dataset_started_df,
        file_metadata_df,
        data_row_df,
        file_completed_df,
        dataset_completed_df,
    ) = build_mesh_df(kafka_df=spark.readStream.format("kafka")
                      .option("kafka.bootstrap.servers", args.bootstrap_servers)
                      .option("subscribe", args.topic)
                      .option("startingOffsets", args.starting_offsets)
                      .option("failOnDataLoss", "false")
                      .option("includeHeaders", "true").load())

    # 1. DATASET_STARTED
    dataset_started_query = (
        dataset_started_df.writeStream
        .foreachBatch(lambda df, bid: write_meta_append_batch(df, bid, "DATASET_STARTED", args))
        .option("checkpointLocation", args.dataset_started_checkpoint_path)
        .trigger(processingTime=args.processing_time)
        .start()
    )

    # 2. FILE_METADATA
    file_metadata_query = (
        file_metadata_df.writeStream
        .foreachBatch(lambda df, bid: write_meta_append_batch(df, bid, "FILE_METADATA", args))
        .option("checkpointLocation", args.file_metadata_checkpoint_path)
        .trigger(processingTime=args.processing_time)
        .start()
    )

    # 3. DATA_ROW
    data_row_query = (
        data_row_df.writeStream
        .foreachBatch(lambda df, bid: write_data_row_batch(df, bid, args))
        .option("checkpointLocation", args.data_checkpoint_path)
        .trigger(processingTime=args.processing_time)
        .start()
    )

    # 4. FILE_COMPLETED
    file_completed_query = (
        file_completed_df.writeStream
        .foreachBatch(lambda df, bid: write_meta_append_batch(df, bid, "FILE_COMPLETED", args))
        .option("checkpointLocation", args.file_completed_checkpoint_path)
        .trigger(processingTime=args.processing_time)
        .start()
    )

    # 5. DATASET_COMPLETED
    dataset_completed_query = (
        dataset_completed_df.writeStream
        .foreachBatch(lambda df, bid: write_meta_append_batch(df, bid, "DATASET_COMPLETED", args))
        .option("checkpointLocation", args.dataset_completed_checkpoint_path)
        .trigger(processingTime=args.processing_time)
        .start()
    )

    print("All streaming queries started successfully in Append mode.")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()