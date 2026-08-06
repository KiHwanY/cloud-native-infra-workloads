#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import argparse
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    expr,
    from_json,
    length,
    lit,
    to_timestamp,
    trim,
    when,
)
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


# =========================================================
# 기본 설정
# =========================================================
DEFAULT_BOOTSTRAP_SERVERS = os.environ.get(
    "ELUNA_KAFKA_BOOTSTRAP_SERVERS",
    "kafka-cluster-a-kafka-bootstrap.kafka.svc.cluster.local:9092",
)

DEFAULT_TOPIC_NAME = os.environ.get(
    "ELUNA_KAFKA_TOPIC",
    "traffic-topic",
)

DEFAULT_GROUP_ID = os.environ.get(
    "ELUNA_KAFKA_GROUP_ID",
    "spark-syslog-consumer-group",
)

# 정상 데이터 저장 경로
DEFAULT_CLEAN_PATH = os.environ.get(
    "ELUNA_YELP_CLEAN_PATH",
    "s3a://eluna-yelp-curated/clean/",
)

# 에러 데이터 저장 경로
DEFAULT_QUARANTINE_PATH = os.environ.get(
    "ELUNA_YELP_QUARANTINE_PATH",
    "s3a://eluna-yelp-rejected/quarantine/",
)

# 정상 데이터 체크포인트 경로
DEFAULT_CLEAN_CHECKPOINT_PATH = os.environ.get(
    "ELUNA_YELP_CLEAN_CHECKPOINT_PATH",
    "s3a://eluna-yelp-curated/checkpoints/yelp_kafka_dq_clean_job/",
)

# 에러 데이터 체크포인트 경로
DEFAULT_QUARANTINE_CHECKPOINT_PATH = os.environ.get(
    "ELUNA_YELP_QUARANTINE_CHECKPOINT_PATH",
    "s3a://eluna-yelp-rejected/checkpoints/yelp_kafka_dq_quarantine_job/",
)


# =========================================================
# SparkSession 생성
# =========================================================
def create_spark_session(app_name: str) -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )


# =========================================================
# Yelp Review 원본 데이터 Schema
# Producer wrapper 안의 data 영역 구조
# =========================================================
def yelp_review_schema() -> StructType:
    return StructType(
        [
            StructField("review_id", StringType(), True),
            StructField("user_id", StringType(), True),
            StructField("business_id", StringType(), True),
            StructField("stars", DoubleType(), True),

            # 오류 검증을 위해 StringType으로 받은 뒤 int cast 검증
            StructField("useful", StringType(), True),
            StructField("funny", StringType(), True),
            StructField("cool", StringType(), True),

            StructField("text", StringType(), True),
            StructField("date", StringType(), True),
            StructField("injected_error_type", StringType(), True),
        ]
    )


# =========================================================
# Producer legacy-json wrapper Schema
# Kafka value 구조:
# {
#   "worker_id": 0,
#   "file_nm": "...json",
#   "file_type": "json",
#   "json_path": "$[0]",
#   "data": {...}
# }
# =========================================================
def legacy_wrapper_schema() -> StructType:
    return StructType(
        [
            StructField("worker_id", IntegerType(), True),
            StructField("file_nm", StringType(), True),
            StructField("file_type", StringType(), True),
            StructField("json_path", StringType(), True),
            StructField("data", yelp_review_schema(), True),
            StructField("_corrupt_record", StringType(), True),
        ]
    )


# =========================================================
# Kafka → DQ DataFrame 생성
# =========================================================
def build_kafka_dq_df(kafka_df: DataFrame) -> DataFrame:
    base_df = kafka_df.select(
        col("key").cast("string").alias("kafka_key"),
        col("value").cast("string").alias("raw_payload"),

        col("topic").alias("kafka_topic"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        col("timestamp").alias("kafka_timestamp"),

        expr("CAST(current_timestamp() AS TIMESTAMP_NTZ)").alias("reg_dt"),
    )

    parsed_df = (
        base_df
        .select(
            "kafka_key",
            "raw_payload",
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
            "reg_dt",
            from_json(
                col("raw_payload"),
                legacy_wrapper_schema(),
                {
                    "mode": "PERMISSIVE",
                    "columnNameOfCorruptRecord": "_corrupt_record",
                },
            ).alias("payload"),
        )
        .select(
            "kafka_key",
            "raw_payload",
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
            "reg_dt",

            col("payload._corrupt_record").alias("_corrupt_record"),
            col("payload.worker_id").alias("worker_id"),
            col("payload.file_nm").alias("file_nm"),
            col("payload.file_type").alias("file_type"),
            col("payload.json_path").alias("json_path"),

            col("payload.data.review_id").alias("review_id"),
            col("payload.data.user_id").alias("user_id"),
            col("payload.data.business_id").alias("business_id"),
            col("payload.data.stars").alias("stars"),
            col("payload.data.useful").alias("useful"),
            col("payload.data.funny").alias("funny"),
            col("payload.data.cool").alias("cool"),
            col("payload.data.text").alias("text"),
            col("payload.data.date").alias("date"),
            col("payload.data.injected_error_type").alias("injected_error_type"),
        )
        .withColumn("date_ts_tmp", to_timestamp(col("date"), "yyyy-MM-dd HH:mm:ss"))
    )

    dq_df = (
        parsed_df
        .withColumn(
            "dq_error_reason",
            when(col("_corrupt_record").isNotNull(), "MALFORMED_JSON")
            .when(
                col("review_id").isNull() | (length(trim(col("review_id"))) == 0),
                "MISSING_REVIEW_ID",
            )
            .when(
                col("user_id").isNull() | (length(trim(col("user_id"))) == 0),
                "MISSING_USER_ID",
            )
            .when(
                col("business_id").isNull() | (length(trim(col("business_id"))) == 0),
                "MISSING_BUSINESS_ID",
            )
            .when(
                (col("stars") < 1.0) | (col("stars") > 5.0) | col("stars").isNull(),
                "INVALID_STARS_RANGE",
            )
            .when(col("date_ts_tmp").isNull(), "INVALID_DATE_FORMAT")
            .when(col("date_ts_tmp") > current_timestamp(), "FUTURE_DATE")
            .when(
                col("useful").cast("int").isNull() | (col("useful").cast("int") < 0),
                "INVALID_USEFUL_VALUE",
            )
            .when(
                col("funny").cast("int").isNull() | (col("funny").cast("int") < 0),
                "INVALID_FUNNY_VALUE",
            )
            .when(
                col("cool").cast("int").isNull() | (col("cool").cast("int") < 0),
                "INVALID_COOL_VALUE",
            )
            .when(
                col("text").isNull() | (length(trim(col("text"))) == 0),
                "MISSING_TEXT",
            )
            .otherwise("VALID"),
        )
        .withColumn("dq_processed_at", current_timestamp())
    )

    return dq_df


# =========================================================
# Clean 저장 배치
# =========================================================
def write_clean_batch(batch_df: DataFrame, batch_id: int, args: argparse.Namespace) -> None:
    batch_df.persist()

    try:
        row_count = batch_df.count()

        print(
            f"[Yelp Clean Batch {batch_id}] "
            f"clean_count={row_count}"
        )

        if row_count > 0:
            (
                batch_df.write
                .format(args.output_format)
                .mode("append")
                .option("mergeSchema", "true")
                .save(args.clean_path)
            )

            print(
                f"[Yelp Clean Batch {batch_id}] "
                f"clean saved rows={row_count} "
                f"path={args.clean_path}"
            )

    finally:
        batch_df.unpersist()


# =========================================================
# Quarantine 저장 배치
# =========================================================
def write_quarantine_batch(batch_df: DataFrame, batch_id: int, args: argparse.Namespace) -> None:
    batch_df.persist()

    try:
        row_count = batch_df.count()

        print(
            f"[Yelp Quarantine Batch {batch_id}] "
            f"quarantine_count={row_count}"
        )

        if row_count > 0:
            (
                batch_df.write
                .format(args.output_format)
                .mode("append")
                .option("mergeSchema", "true")
                .save(args.quarantine_path)
            )

            print(
                f"[Yelp Quarantine Batch {batch_id}] "
                f"quarantine saved rows={row_count} "
                f"path={args.quarantine_path}"
            )

    finally:
        batch_df.unpersist()


# =========================================================
# Argument
# =========================================================
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Kafka topic to S3 clean/quarantine Yelp review streaming job"
    )

    parser.add_argument("--bootstrap-servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    parser.add_argument("--topic", default=DEFAULT_TOPIC_NAME)
    parser.add_argument("--group-id", default=DEFAULT_GROUP_ID)

    parser.add_argument("--clean-path", default=DEFAULT_CLEAN_PATH)
    parser.add_argument("--quarantine-path", default=DEFAULT_QUARANTINE_PATH)

    parser.add_argument("--clean-checkpoint-path", default=DEFAULT_CLEAN_CHECKPOINT_PATH)
    parser.add_argument("--quarantine-checkpoint-path", default=DEFAULT_QUARANTINE_CHECKPOINT_PATH)

    # Delta로 저장. parquet으로 바꾸고 싶으면 --output-format parquet
    parser.add_argument("--output-format", default="delta")

    parser.add_argument("--starting-offsets", default="latest")
    parser.add_argument("--processing-time", default="30 seconds")

    return parser.parse_args()


# =========================================================
# Main
# =========================================================
def main() -> None:
    args = parse_args()

    spark = create_spark_session("eluna-yelp-kafka-dq-streaming")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "4")

    print("===============================================")
    print("Yelp Kafka DQ Streaming Job Started")
    print(f"bootstrap_servers           = {args.bootstrap_servers}")
    print(f"topic                       = {args.topic}")
    print(f"group_id                    = {args.group_id}")
    print(f"clean_path                  = {args.clean_path}")
    print(f"quarantine_path             = {args.quarantine_path}")
    print(f"clean_checkpoint_path       = {args.clean_checkpoint_path}")
    print(f"quarantine_checkpoint_path  = {args.quarantine_checkpoint_path}")
    print(f"output_format               = {args.output_format}")
    print(f"starting_offsets            = {args.starting_offsets}")
    print(f"processing_time             = {args.processing_time}")
    print("===============================================")

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .option("kafka.group.id", args.group_id)
        .load()
    )

    dq_df = build_kafka_dq_df(kafka_df)

    # =====================================================
    # 정상 데이터 Stream
    # 저장 컬럼: review_id, log_content, reg_dt, batch_id
    # =====================================================
    clean_df = (
        dq_df
        .filter(col("dq_error_reason") == "VALID")
        .select(
            col("review_id"),
            col("raw_payload").alias("log_content"),
            col("reg_dt"),
        )
    )

    # =====================================================
    # 에러 데이터 Stream
    # 에러 원인 확인용 컬럼 포함
    # =====================================================
    quarantine_df = (
        dq_df
        .filter(col("dq_error_reason") != "VALID")
        .select(
            col("review_id"),
            col("raw_payload").alias("log_content"),
            col("dq_error_reason"),
            col("injected_error_type"),
            col("reg_dt"),
            col("dq_processed_at"),
            col("kafka_key"),
            col("kafka_topic"),
            col("kafka_partition"),
            col("kafka_offset"),
            col("kafka_timestamp"),
        )
    )

    clean_query = (
        clean_df.writeStream
        .foreachBatch(
            lambda df, batch_id: write_clean_batch(
                df.withColumn("batch_id", lit(batch_id)),
                batch_id,
                args,
            )
        )
        .option("checkpointLocation", args.clean_checkpoint_path)
        .trigger(processingTime=args.processing_time)
        .start()
    )

    quarantine_query = (
        quarantine_df.writeStream
        .foreachBatch(
            lambda df, batch_id: write_quarantine_batch(
                df.withColumn("batch_id", lit(batch_id)),
                batch_id,
                args,
            )
        )
        .option("checkpointLocation", args.quarantine_checkpoint_path)
        .trigger(processingTime=args.processing_time)
        .start()
    )

    print("Clean and quarantine streaming queries started.")

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()