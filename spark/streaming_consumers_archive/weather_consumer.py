#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Weather Kafka Consumer -> Ceph Object Storage (Delta Lake)
Spark Structured Streaming 기반 (동적 스키마 / tier 헤더 우선)
"""

import argparse
import datetime
import json
import os
import sys
import time
from functools import reduce

print("========== PYTHON INFO ==========")
print("executable =", sys.executable)
print("=================================")

from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql.functions import (
    coalesce,
    col,
    current_timestamp,
    explode_outer,
    from_json,
    lit,
    to_date,
    udf,
)
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from delta.tables import DeltaTable


# =========================================================
# 기본 설정
# =========================================================
DEFAULT_BOOTSTRAP_SERVERS = os.environ.get(
    "WEATHER_KAFKA_BOOTSTRAP_SERVERS",
    "kafka-cluster-a-kafka-bootstrap.kafka.svc.cluster.local:9092",
)

DEFAULT_QUARANTINE_PATH = os.environ.get(
    "WEATHER_QUARANTINE_PATH", "s3a://weather-quarantine/data/"
)
DEFAULT_QUARANTINE_CHECKPOINT = os.environ.get(
    "WEATHER_QUARANTINE_CHECKPOINT", "s3a://weather-quarantine/checkpoints/quarantine/"
)

DEFAULT_SCHEMA_REGISTRY_PATH = os.environ.get(
    "WEATHER_SCHEMA_REGISTRY_PATH", "s3a://weather-schema-registry/registry/"
)

# 티어별 토픽/버킷 매핑.
# 구독 토픽은 여전히 "이 스트림이 기본적으로 어떤 티어인지"의 폴백 기준으로 쓴다.
# 실제 라우팅은 tier 헤더를 1순위로 신뢰한다 (resolve_tier 참고).
TIERS = {
    "bronze": {
        "topic": os.environ.get("WEATHER_TOPIC_BRONZE", "weather-bronze"),
        "data_path": os.environ.get("WEATHER_BRONZE_PATH", "s3a://weather-bronze/data/"),
        "checkpoint": os.environ.get(
            "WEATHER_BRONZE_CHECKPOINT", "s3a://weather-bronze/checkpoints/data/"
        ),
    },
    "silver": {
        "topic": os.environ.get("WEATHER_TOPIC_SILVER", "weather-silver"),
        "data_path": os.environ.get("WEATHER_SILVER_PATH", "s3a://weather-silver/data/"),
        "checkpoint": os.environ.get(
            "WEATHER_SILVER_CHECKPOINT", "s3a://weather-silver/checkpoints/data/"
        ),
    },
    "gold": {
        "topic": os.environ.get("WEATHER_TOPIC_GOLD", "weather-gold"),
        "data_path": os.environ.get("WEATHER_GOLD_PATH", "s3a://weather-gold/data/"),
        "checkpoint": os.environ.get(
            "WEATHER_GOLD_CHECKPOINT", "s3a://weather-gold/checkpoints/data/"
        ),
    },
}

# 파티션 키 원본 컬럼 (Mesh 스키마 안의 컬럼명. meta 헤더로 들어오는 이름과 일치해야 한다)
# 레코드 종류(job / edge / node 등)마다 있는 날짜 컬럼이 다를 수 있어서,
# 우선순위 순으로 후보를 두고 존재하는 값을 순서대로 사용한다 (coalesce).
# 예: job 레코드는 last_run_dt, edge 레코드는 last_run_dt가 없고 reg_dt/mdfcn_dt만 있음.
PARTITION_SOURCE_CANDIDATES = ["last_run_dt", "reg_dt", "mdfcn_dt"]
PARTITION_SOURCE = PARTITION_SOURCE_CANDIDATES[0]  # 하위 호환용 (로그 등에서만 참고)
PARTITION_COL = "run_date"

# 자연키. 이게 null이면 파싱 실패로 보고 격리한다.
NATURAL_KEY_COL = "clct_job_id"

# Kafka 소스 + 헤더에서 뽑는 계보(lineage) 컬럼. 모든 파싱 단계에서 함께 끌고 다닌다.
LINEAGE_COLS = [
    "trace_id", "tier_header", "kafka_key", "kafka_topic", "kafka_partition",
    "kafka_offset", "kafka_timestamp", "source", "record_index", "record_count",
]

# 격리(quarantine) 사유 상수. 문자열을 코드 곳곳에 흩뿌리지 않고 한 곳에서 관리한다.
REASON_TIER_MISMATCH = "TIER_HEADER_MISMATCH"        # tier 헤더가 구독 토픽과 다름
REASON_META_MISSING = "META_HEADER_MISSING"          # meta 헤더도 없고, 등록된 스키마도 없음
REASON_META_INVALID_JSON = "META_HEADER_INVALID_JSON"  # meta 헤더가 JSON으로 파싱 안 됨
REASON_TYPE_CONFLICT = "TYPE_CONFLICT"               # 같은 컬럼, 다른 타입 충돌
REASON_SCHEMA_PARSE_FAILED = "SCHEMA_PARSE_FAILED"   # 파싱은 됐으나 자연키가 null
REASON_SCHEMA_REGISTRY_UNAVAILABLE = "SCHEMA_REGISTRY_UNAVAILABLE"  # 레지스트리 영속화 재시도 소진
REASON_META_TOO_FRAGMENTED = "META_TOO_FRAGMENTED"   # 배치 안 meta 조합 수가 임계치 초과

DEFAULT_MAX_META_GROUPS_PER_BATCH = 50


# =========================================================
# meta 헤더 타입 문자열 -> Spark 타입 매핑
# =========================================================
TYPE_NAME_MAP = {
    "long": LongType(),
    "int": IntegerType(),
    "integer": IntegerType(),
    "number": DoubleType(),      # Mesh가 보내는 "Number" — int/float 구분 안 하므로 Double로 통일
    "string": StringType(),
    "text": StringType(),
    "double": DoubleType(),
    "float": DoubleType(),
    "timestamp": TimestampType(),
    "datetime": TimestampType(), # Mesh가 보내는 "Datetime"
    "date": DateType(),
    "boolean": BooleanType(),
}


def resolve_spark_type(type_name: str):
    """meta 헤더의 타입 문자열(대소문자 무관)을 Spark 타입으로 변환.
    모르는 타입명이 오면 안전하게 StringType으로 대체하고 경고를 남긴다."""
    t = TYPE_NAME_MAP.get(str(type_name).strip().lower())
    if t is None:
        print(f"[WARN] 알 수 없는 meta 타입 '{type_name}' -> StringType으로 대체")
        return StringType()
    return t


# =========================================================
# 스키마 레지스트리 (Delta 테이블에 tier별 컬럼/타입 누적 저장)
# =========================================================
REGISTRY_SCHEMA = StructType([
    StructField("tier", StringType(), False),
    StructField("col_name", StringType(), False),
    StructField("col_type", StringType(), False),
    StructField("updated_at", TimestampType(), True),
])


def init_schema_registry(spark: SparkSession, path: str) -> None:
    try:
        DeltaTable.forPath(spark, path)
        print(f"[Initialize] schema registry already exists at {path}")
    except Exception:
        empty = spark.createDataFrame([], REGISTRY_SCHEMA)
        empty.write.format("delta").mode("overwrite").save(path)
        print(f"[Initialize] schema registry created at {path}")


# =========================================================
# txn 세대(generation) id - Delta 멱등 쓰기(txnAppId/txnVersion)가
# 체크포인트 재생성 시에도 안전하게 동작하도록 돕는다.
# =========================================================
def _hadoop_path_exists(spark: SparkSession, path: str) -> bool:
    """Hadoop FileSystem API로 경로 존재 여부를 직접 확인한다."""
    jvm = spark.sparkContext._jvm
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    uri = jvm.java.net.URI(path)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, hadoop_conf)
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    return bool(fs.exists(hpath))


def get_or_create_txn_generation(spark: SparkSession, checkpoint_path: str) -> str:
    """
    checkpoint 디렉터리 밑에 세대 마커를 두고 UUID를 관리한다.
    체크포인트가 살아있는 한 같은 세대 id가 유지되고, 체크포인트가 삭제되면
    마커도 함께 사라지므로 다음 시작 때 새 세대 id가 발급된다.
    """
    marker_path = checkpoint_path.rstrip("/") + "/_txn_generation/"

    if _hadoop_path_exists(spark, marker_path):
        try:
            rows = spark.read.text(marker_path).take(1)
        except Exception as exc:
            raise RuntimeError(
                f"txn generation 마커가 존재하는데 읽기에 실패했습니다 ({marker_path}). "
                f"권한/네트워크 문제일 수 있어 임의로 새 세대를 발급하지 않고 기동을 "
                f"중단합니다: {exc}"
            ) from exc

        if rows and rows[0][0].strip():
            gen = rows[0][0].strip()
            print(f"[Initialize] txn generation 기존 값 사용: {marker_path} -> {gen}")
            return gen

        raise RuntimeError(f"txn generation 마커가 존재하지만 내용이 비어 있습니다: {marker_path}")

    # 여기까지 왔다는 건 exists() 기준으로 마커가 정말 없다는 뜻이다.
    # 최초 실행이거나, 체크포인트가 삭제됐다가 새로 생성된 경우다.
    import uuid
    gen = uuid.uuid4().hex
    spark.createDataFrame([(gen,)], ["generation"]).coalesce(1).write.mode("overwrite").text(marker_path)
    print(f"[Initialize] txn generation 신규 발급: {marker_path} -> {gen}")
    return gen


def load_schema_registry(spark: SparkSession, path: str) -> dict:
    """{tier: {col_name: col_type}} 형태로 로드."""
    registry: dict = {}
    df = spark.read.format("delta").load(path)
    for row in df.collect():
        registry.setdefault(row["tier"], {})[row["col_name"]] = row["col_type"]
    return registry


def upsert_schema_registry(spark: SparkSession, path: str, rows: list, max_retries: int = 6) -> None:
    """
    rows: [(tier, col_name, col_type), ...] 신규/변경분만 upsert.
    동시성 충돌(ConcurrentAppendException 등)은 지수 백오프로 재시도하고,
    그 외 예외는 즉시 올린다.
    """
    if not rows:
        return

    update_df = spark.createDataFrame(
        [
            Row(tier=t, col_name=c, col_type=ty, updated_at=datetime.datetime.utcnow())
            for t, c, ty in rows
        ],
        REGISTRY_SCHEMA,
    )

    last_exc = None
    for attempt in range(1, max_retries + 1):
        try:
            delta_tbl = DeltaTable.forPath(spark, path)
            (
                delta_tbl.alias("tgt")
                .merge(
                    update_df.alias("src"),
                    "tgt.tier = src.tier AND tgt.col_name = src.col_name",
                )
                .whenMatchedUpdate(set={"col_type": "src.col_type", "updated_at": "src.updated_at"})
                .whenNotMatchedInsertAll()
                .execute()
            )
            return
        except Exception as exc:
            last_exc = exc
            msg = str(exc)
            is_concurrency_conflict = any(
                keyword in msg
                for keyword in (
                    "ConcurrentAppendException",
                    "ConcurrentDeleteReadException",
                    "ConcurrentDeleteDeleteException",
                    "MetadataChangedException",
                    "ProtocolChangedException",
                    "ConcurrentTransactionException",
                )
            )
            if not is_concurrency_conflict:
                raise
            wait_s = min(2 ** attempt, 15)
            print(
                f"[WARN] schema registry MERGE 동시성 충돌 "
                f"(attempt {attempt}/{max_retries}) -> {wait_s}s 후 재시도: {msg[:200]}"
            )
            time.sleep(wait_s)

    raise RuntimeError(f"schema registry upsert 재시도({max_retries}회) 초과: {last_exc}")


def merge_meta_into_registry(registry: dict, tier: str, meta: dict):
    """
    기존 컬럼+타입이 있으면 유지, 새 컬럼이면 추가, 타입 충돌 시 레지스트리는
    건드리지 않고 conflicts로 반환한다 (실제 격리 여부는 호출부가 결정).
    """
    tier_schema = dict(registry.get(tier, {}))
    to_upsert = []
    conflicts = []

    for col_name, type_name in meta.items():
        type_name = str(type_name)
        if col_name not in tier_schema:
            to_upsert.append((tier, col_name, type_name))
        elif tier_schema[col_name] != type_name:
            conflicts.append((col_name, tier_schema[col_name], type_name))

    if conflicts:
        for col_name, old_type, new_type in conflicts:
            print(
                f"[SchemaRegistry:{tier}] 타입 충돌 감지: {col_name} "
                f"기존={old_type} 신규={new_type} -> 레지스트리 미반영, 레코드 격리 대상"
            )
        return tier_schema, [], conflicts

    for tier_dummy, col_name, type_name in to_upsert:
        tier_schema[col_name] = type_name
        print(f"[SchemaRegistry:{tier}] 신규 컬럼 추가(영속화 대기): {col_name} ({type_name})")

    return tier_schema, to_upsert, []


def build_struct_type_from_registry(tier_schema: dict) -> StructType:
    fields = [
        StructField(col_name, resolve_spark_type(type_name), True)
        for col_name, type_name in tier_schema.items()
    ]
    return StructType(fields)


# =========================================================
# tier 식별 (헤더 1순위)
# =========================================================
def resolve_tier(tier_header, fallback_tier: str) -> str:
    """tier 헤더 값을 1순위로 신뢰해서 티어를 확정한다.
    헤더가 없거나 TIERS에 없는 값이면 구독 토픽 기준 fallback_tier를 쓴다."""
    if tier_header:
        normalized = str(tier_header).strip().lower()
        if normalized in TIERS:
            return normalized
        print(f"[WARN] 알 수 없는 tier 헤더 값 '{tier_header}' -> fallback '{fallback_tier}' 사용")
    return fallback_tier


# =========================================================
# SparkSession
# =========================================================
def create_spark_session(app_name: str) -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.databricks.delta.properties.defaults.autoOptimize.optimizeWrite", "true")
        .config("spark.databricks.delta.properties.defaults.autoOptimize.autoCompact", "true")
        .config("spark.databricks.delta.maxCommitAttempts", "30")
        .config("spark.hadoop.fs.s3a.create.conditional.enabled", "true")
        .getOrCreate()
    )


# =========================================================
# 컬럼명 방어
# =========================================================
DELTA_FORBIDDEN_CHARS = " ,;{}()\n\t="


def sanitize_column_name(name: str) -> str:
    out = str(name)
    for ch in DELTA_FORBIDDEN_CHARS:
        out = out.replace(ch, "_")
    while "__" in out:
        out = out.replace("__", "_")
    return out.strip("_") or "unknown"


def sanitize_df_columns(df: DataFrame, label: str = "") -> DataFrame:
    renamed = 0
    for c in df.columns:
        safe = sanitize_column_name(c)
        if safe != c:
            df = df.withColumnRenamed(c, safe)
            renamed += 1
            print(f"[{label}] 컬럼명 정규화: {c!r} -> {safe!r}")
    if renamed:
        print(f"[{label}] 총 {renamed}개 컬럼명 정규화됨")
    return df


# =========================================================
# Kafka 헤더 추출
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


META_INVALID_SENTINEL = "__INVALID__"


def _normalize_meta_json(meta_str):
    if meta_str is None:
        return None
    try:
        parsed = json.loads(meta_str)
        if not isinstance(parsed, dict):
            return META_INVALID_SENTINEL
        normalized = {
            str(k).strip(): str(v).strip().lower()
            for k, v in parsed.items()
        }
        return json.dumps(normalized, sort_keys=True, ensure_ascii=False)
    except Exception:
        return META_INVALID_SENTINEL


normalize_meta_udf = udf(_normalize_meta_json, StringType())


# =========================================================
# Kafka -> 티어별 원시(raw) DataFrame
# =========================================================
def build_raw_tier_stream(spark: SparkSession, tier: str, args: argparse.Namespace):
    conf = TIERS[tier]

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", conf["topic"])
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .option("includeHeaders", "true")
        .option("maxOffsetsPerTrigger", str(args.max_offsets_per_trigger))
        .load()
    )

    get_trace_id = make_header_udf("trace_id")
    get_tier = make_header_udf("tier")
    get_meta = make_header_udf("meta")
    get_source = make_header_udf("source")
    get_record_index = make_header_udf("record_index")
    get_record_count = make_header_udf("record_count")

    raw_df = (
        kafka_df
        .select(
            col("key").cast("string").alias("kafka_key"),
            col("value").cast("string").alias("raw_value"),
            col("topic").alias("kafka_topic"),
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset"),
            col("timestamp").alias("kafka_timestamp"),
            col("headers"),
        )
        .withColumn("trace_id", get_trace_id(col("headers")))
        .withColumn("tier_header", get_tier(col("headers")))     # 1순위 tier 식별용
        .withColumn("meta_header", get_meta(col("headers")))     # 원본 meta (격리 시 참고용)
        .withColumn("meta_norm", normalize_meta_udf(col("meta_header")))  # 그룹핑용 canonical meta
        .withColumn("source", get_source(col("headers")))
        .withColumn("record_index", get_record_index(col("headers")))
        .withColumn("record_count", get_record_count(col("headers")))
        .drop("headers")
    )

    return raw_df


# =========================================================
# 마이크로배치 처리: tier 확정 -> 레지스트리 병합 -> 동적 파싱 -> 정상/격리 분리 -> 적재
# =========================================================
def process_and_write_batch(
    raw_batch_df: DataFrame,
    batch_id: int,
    subscribed_tier: str,
    args: argparse.Namespace,
    registry_state: dict,
    txn_generation: str,
) -> None:
    if raw_batch_df.rdd.isEmpty():
        return

    raw_batch_df.persist()
    try:
        total = raw_batch_df.count()
        print(f"[{subscribed_tier.upper()} Batch {batch_id}] 수신 건수 = {total}")
        if total == 0:
            return

        # >>> DEBUG: 원본 헤더 값 샘플 확인 (문제 해결 후 제거 예정)
        raw_batch_df.select("tier_header", "meta_header", "meta_norm").show(5, truncate=100)
        # <<< DEBUG

        spark = raw_batch_df.sparkSession
        registry = registry_state["registry"]

        pairs = sorted(
            raw_batch_df.select("tier_header", "meta_norm").distinct().collect(),
            key=lambda r: (r["tier_header"] or "", r["meta_norm"] or ""),
        )

        max_groups = getattr(args, "max_meta_groups_per_batch", DEFAULT_MAX_META_GROUPS_PER_BATCH)
        if len(pairs) > max_groups:
            print(
                f"[ERROR] [{subscribed_tier.upper()} Batch {batch_id}] meta 조합 {len(pairs)}개 "
                f"(임계치 {max_groups}) 초과 -> 배치 전체 격리. 상류(Mesh) meta 발행 방식 점검 필요."
            )
            write_quarantine_batch(
                raw_batch_df.select(
                    lit(subscribed_tier.upper()).alias("tier"),
                    lit(REASON_META_TOO_FRAGMENTED).alias("reason"),
                    col("raw_value").alias("original"),
                    *LINEAGE_COLS,
                ),
                batch_id, subscribed_tier, args, txn_generation,
            )
            return

        good_parts = []
        bad_parts = []

        def to_quarantine(df: DataFrame, reason: str, tier_label: str) -> DataFrame:
            """subset_df(원시 컬럼)를 quarantine 스키마로 셀렉트."""
            return df.select(
                lit(tier_label.upper()).alias("tier"),
                lit(reason).alias("reason"),
                col("raw_value").alias("original"),
                *LINEAGE_COLS,
            )

        for pair in pairs:
            th, mn = pair["tier_header"], pair["meta_norm"]
            resolved_tier = resolve_tier(th, subscribed_tier)  # tier 1순위 식별

            # >>> DEBUG: 원인 파악용 임시 로그 (문제 해결 후 제거 예정)
            print(
                f"[DEBUG Batch {batch_id}] tier_header={th!r} resolved_tier={resolved_tier!r} "
                f"subscribed_tier={subscribed_tier!r} meta_norm={mn!r}"
            )
            # <<< DEBUG

            subset_df = raw_batch_df.filter(
                (col("tier_header") == th if th is not None else col("tier_header").isNull())
                & (col("meta_norm") == mn if mn is not None else col("meta_norm").isNull())
            )

            # 1) tier 헤더가 구독 토픽과 다르면 크로스 라우팅하지 않고 즉시 격리.
            if resolved_tier != subscribed_tier:
                print(f"[DEBUG Batch {batch_id}] -> QUARANTINE: TIER_HEADER_MISMATCH "
                      f"(resolved={resolved_tier!r} vs subscribed={subscribed_tier!r})")  # DEBUG
                bad_parts.append(to_quarantine(subset_df, REASON_TIER_MISMATCH, subscribed_tier))
                continue

            if mn == META_INVALID_SENTINEL:
                print(f"[DEBUG Batch {batch_id}] -> QUARANTINE: META_HEADER_INVALID_JSON "
                      f"(raw meta_header 확인 필요, meta_norm={mn!r})")  # DEBUG
                bad_parts.append(to_quarantine(subset_df, REASON_META_INVALID_JSON, resolved_tier))
                continue

            meta_dict = json.loads(mn) if mn is not None else None

            # meta도 없고, 이 tier에 대해 이전에 알아둔 스키마도 없으면 파싱 불가 -> 즉시 격리
            if not meta_dict and resolved_tier not in registry:
                print(f"[DEBUG Batch {batch_id}] -> QUARANTINE: META_HEADER_MISSING "
                      f"(meta_dict={meta_dict!r}, registry_keys={list(registry.keys())})")  # DEBUG
                bad_parts.append(to_quarantine(subset_df, REASON_META_MISSING, resolved_tier))
                continue

            # >>> DEBUG: 여기까지 왔다는 건 정상 파싱 경로로 진입했다는 뜻
            print(f"[DEBUG Batch {batch_id}] -> 정상 파싱 진입, "
                  f"meta_dict keys={list(meta_dict.keys()) if meta_dict else None}")
            # <<< DEBUG

            if meta_dict:
                tier_schema, to_upsert, conflicts = merge_meta_into_registry(
                    registry, resolved_tier, meta_dict
                )
                if conflicts:
                    print(f"[DEBUG Batch {batch_id}] -> QUARANTINE: TYPE_CONFLICT "
                          f"conflicts={conflicts}")  # DEBUG
                    bad_parts.append(to_quarantine(subset_df, REASON_TYPE_CONFLICT, resolved_tier))
                    continue
                if to_upsert:
                    try:
                        upsert_schema_registry(spark, args.schema_registry_path, to_upsert)
                    except Exception as exc:
                        print(
                            f"[ERROR] [{subscribed_tier.upper()} Batch {batch_id}] "
                            f"schema registry 영속화 최종 실패 (tier={resolved_tier}): {exc}"
                        )
                        bad_parts.append(
                            to_quarantine(subset_df, REASON_SCHEMA_REGISTRY_UNAVAILABLE, resolved_tier)
                        )
                        continue
                # 영속화가 성공했을 때만 in-memory 레지스트리에 커밋한다.
                registry[resolved_tier] = tier_schema
            else:
                # meta 헤더가 이번엔 없지만, 이전에 등록된 스키마로 계속 파싱 가능
                tier_schema = registry[resolved_tier]

            struct_schema = build_struct_type_from_registry(tier_schema)

            parsed = (
                subset_df
                .withColumn("parsed_array", from_json(col("raw_value"), ArrayType(struct_schema)))
                .withColumn("parsed_row", explode_outer(col("parsed_array")))
                .select(
                    col("raw_value").alias("original_value"),
                    col("parsed_row.*"),
                    *LINEAGE_COLS,
                )
            )

            # 파티션 소스 후보 중, 이번 meta로 파싱된 결과에 실제로 존재하는 컬럼만 사용.
            # 레코드 종류(job/edge/node 등)마다 있는 날짜 컬럼이 다르므로, 우선순위
            # 순서대로 값이 있는 첫 컬럼을 coalesce로 채택한다.
            available_partition_cols = [
                c for c in PARTITION_SOURCE_CANDIDATES if c in parsed.columns
            ]

            # bronze는 원본을 그대로 보존하는 계층이라, 특정 컬럼(자연키 포함)이 비어
            # 있다는 이유만으로는 격리하지 않는다. clct_job_id도 항상 오는 게 아니므로
            # 자연키 요건은 격리 기준에서 제외한다. silver/gold 단계에서 결측값을
            # 채워 넣는 것이 파이프라인 설계 의도다.
            #
            # 격리 대상은 "이 meta 스키마의 비즈니스 컬럼이 단 하나도 채워지지 않은
            # 레코드"로 한정한다 - 이는 tier/meta 헤더 문제(이미 앞단에서 걸러짐)가
            # 아니라, raw_value(JSON 본문) 자체가 깨져서 from_json이 전혀 매칭을
            # 못 시킨 경우를 뜻한다. 이런 레코드는 어떤 필드도 못 건지므로 격리한다.
            business_cols = [f.name for f in struct_schema.fields]
            if business_cols:
                all_business_null_cond = reduce(
                    lambda a, b: a & b, [col(c).isNull() for c in business_cols]
                )
                ok_cond = ~all_business_null_cond
            else:
                # 이 tier에 대해 알려진 컬럼이 하나도 없는 경우 - 파싱할 스키마 자체가
                # 없으므로 격리 (사실상 META_HEADER_MISSING 분기에서 이미 걸러짐).
                ok_cond = lit(False)

            # >>> DEBUG: 파싱 진단 - 완전 파싱 실패(전 컬럼 null) 여부 + 파티션 fallback
            # 사용 현황 (문제 해결 후 제거 예정)
            if business_cols or available_partition_cols:
                diag_all_null = ~ok_cond
                diag_partition_null = (
                    coalesce(*[col(c) for c in available_partition_cols]).isNull()
                    if available_partition_cols else lit(True)
                )
                diag_rows = (
                    parsed.select(
                        diag_all_null.alias("all_business_cols_null"),
                        diag_partition_null.alias("partition_fallback_used"),
                    )
                    .groupBy("all_business_cols_null", "partition_fallback_used")
                    .count()
                    .collect()
                )
                print(
                    f"[DEBUG Batch {batch_id}] 파싱 진단 (tier={resolved_tier}, "
                    f"partition_candidates_found={available_partition_cols}) "
                    f"- all_business_cols_null=True면 격리, partition_fallback_used=True면 "
                    f"ingested_at으로 파티션: "
                    f"{[(r['all_business_cols_null'], r['partition_fallback_used'], r['count']) for r in diag_rows]}"
                )
            # <<< DEBUG

            good = parsed.filter(ok_cond).drop("original_value")

            # 파티션 값: 후보 컬럼들을 등록된 타입에 맞게 date로 변환해 우선순위대로 coalesce.
            # 전부 null이면(레코드에 날짜 정보가 전혀 없으면) ingested_at(적재 시각) 날짜로 대체 -
            # bronze는 원본 보존이 우선이라 파티션 값이 없다는 이유로 격리하지 않는다.
            date_exprs = []
            for c in available_partition_cols:
                src_type = tier_schema.get(c, "string").strip().lower()
                if src_type in ("timestamp", "datetime"):
                    date_exprs.append(to_date(col(c)))
                else:
                    date_exprs.append(to_date(col(c).substr(1, 10), "yyyy-MM-dd"))
            date_exprs.append(to_date(current_timestamp()))  # 최종 fallback
            good = good.withColumn(PARTITION_COL, coalesce(*date_exprs))
            good = good.withColumn("ingested_at", current_timestamp())

            bad = (
                parsed.filter(~ok_cond)
                .select(
                    lit(resolved_tier.upper()).alias("tier"),
                    lit(REASON_SCHEMA_PARSE_FAILED).alias("reason"),
                    col("original_value").alias("original"),
                    *LINEAGE_COLS,
                )
            )

            good_parts.append(good)
            bad_parts.append(bad)

        # 이 스트림은 항상 subscribed_tier 하나로만 적재한다 (크로스 라우팅 없음).
        if good_parts:
            merged_good = good_parts[0]
            for extra in good_parts[1:]:
                merged_good = merged_good.unionByName(extra, allowMissingColumns=True)
            write_tier_batch(merged_good, batch_id, subscribed_tier, args, txn_generation)

        if bad_parts:
            merged_bad = bad_parts[0]
            for extra in bad_parts[1:]:
                merged_bad = merged_bad.unionByName(extra, allowMissingColumns=True)
            write_quarantine_batch(merged_bad, batch_id, subscribed_tier, args, txn_generation)

    finally:
        raw_batch_df.unpersist()


# =========================================================
# Writer
# =========================================================
def write_tier_batch(
    batch_df: DataFrame,
    batch_id: int,
    tier: str,
    args: argparse.Namespace,
    txn_generation: str,
) -> None:
    if batch_df.rdd.isEmpty():
        return

    batch_df.persist()
    try:
        row_count = batch_df.count()
        print(f"[{tier.upper()} Batch {batch_id}] 정상 적재 대상 = {row_count}")
        if row_count == 0:
            return

        batch_df = sanitize_df_columns(batch_df, f"{tier.upper()} Batch {batch_id}")

        writer = (
            batch_df.write
            .format(args.output_format)
            .mode("append")
            .partitionBy(PARTITION_COL)
            .option("mergeSchema", "true")
        )
        if args.output_format == "delta":
            writer = writer.option(
                "txnAppId", f"weather-{tier}-data-{txn_generation}"
            ).option("txnVersion", batch_id)

        writer.save(TIERS[tier]["data_path"])
        print(f"[{tier.upper()} Batch {batch_id}] Append 완료 -> {TIERS[tier]['data_path']}")
    finally:
        batch_df.unpersist()


def write_quarantine_batch(
    batch_df: DataFrame,
    batch_id: int,
    tier: str,
    args: argparse.Namespace,
    txn_generation: str,
) -> None:
    if batch_df.rdd.isEmpty():
        return

    batch_df.persist()
    try:
        row_count = batch_df.count()
        if row_count == 0:
            return

        print(f"[{tier.upper()} QUARANTINE Batch {batch_id}] 격리 건수 = {row_count}")

        writer = (
            batch_df.write
            .format(args.output_format)
            .mode("append")
            .partitionBy("tier")
            .option("mergeSchema", "true")
        )
        if args.output_format == "delta":
            writer = writer.option(
                "txnAppId", f"weather-{tier}-quarantine-{txn_generation}"
            ).option("txnVersion", batch_id)

        writer.save(args.quarantine_path)
        print(f"[{tier.upper()} QUARANTINE Batch {batch_id}] 적재 완료")
    finally:
        batch_df.unpersist()


# =========================================================
# Delta 테이블 사전 초기화
# =========================================================
def init_delta_table(
    spark: SparkSession,
    path: str,
    schema: StructType,
    partition_col: str,
    label: str,
) -> None:
    try:
        DeltaTable.forPath(spark, path)
        print(f"[Initialize] {label} Delta table already exists at {path}")
        return
    except Exception:
        pass

    print(f"[Initialize] {label} not found. Forcing physical creation at {path}")

    empty = spark.createDataFrame([], schema)
    (
        empty.write
        .format("delta")
        .mode("overwrite")
        .partitionBy(partition_col)
        .save(path)
    )
    print(f"[Initialize] {label} initialized.")


def build_lineage_schema_fields() -> list:
    return [
        StructField("trace_id", StringType(), True),
        StructField("tier_header", StringType(), True),
        StructField("source", StringType(), True),
        StructField("record_index", StringType(), True),
        StructField("record_count", StringType(), True),
        StructField("kafka_key", StringType(), True),
        StructField("kafka_topic", StringType(), True),
        StructField("kafka_partition", IntegerType(), True),
        StructField("kafka_offset", LongType(), True),
        StructField("kafka_timestamp", TimestampType(), True),
        StructField(PARTITION_COL, DateType(), True),
        StructField("ingested_at", TimestampType(), True),
    ]


def build_full_schema_from_registry(tier: str, registry: dict) -> StructType:
    """
    레지스트리에 이미 알려진 컬럼이 있으면 그걸로 사전 스키마를 만든다.
    아직 아무 것도 모르면(첫 실행) 계보 컬럼만으로 최소 스키마를 만든다.
    """
    tier_schema = registry.get(tier, {})
    mesh_fields = [
        StructField(col_name, resolve_spark_type(type_name), True)
        for col_name, type_name in tier_schema.items()
    ]
    return StructType(mesh_fields + build_lineage_schema_fields())


def build_quarantine_schema() -> StructType:
    return StructType([
        StructField("tier", StringType(), True),
        StructField("reason", StringType(), True),
        StructField("original", StringType(), True),
        StructField("trace_id", StringType(), True),
        StructField("tier_header", StringType(), True),
        StructField("source", StringType(), True),
        StructField("record_index", StringType(), True),
        StructField("record_count", StringType(), True),
        StructField("kafka_key", StringType(), True),
        StructField("kafka_topic", StringType(), True),
        StructField("kafka_partition", IntegerType(), True),
        StructField("kafka_offset", LongType(), True),
        StructField("kafka_timestamp", TimestampType(), True),
        StructField("quarantined_at", TimestampType(), True),
    ])


# =========================================================
# Argument & Main
# =========================================================
def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Weather Kafka -> Ceph Delta Spark Streaming Consumer (동적 스키마)"
    )
    p.add_argument("--bootstrap-servers", default=DEFAULT_BOOTSTRAP_SERVERS)
    p.add_argument("--tiers", default="bronze,silver,gold",
                   help="구독할 토픽의 기본 티어(폴백용). 콤마 구분")
    p.add_argument("--quarantine-path", default=DEFAULT_QUARANTINE_PATH)
    p.add_argument("--schema-registry-path", default=DEFAULT_SCHEMA_REGISTRY_PATH)
    p.add_argument("--output-format", default="delta")
    p.add_argument("--starting-offsets", default="latest")
    p.add_argument("--processing-time", default="30 seconds")
    p.add_argument("--max-offsets-per-trigger", type=int, default=100000)
    p.add_argument("--shuffle-partitions", type=int, default=12)
    p.add_argument("--max-meta-groups-per-batch", type=int, default=DEFAULT_MAX_META_GROUPS_PER_BATCH,
                   help="배치당 허용할 (tier_header, meta) 조합 최대 개수. 초과 시 배치 전체 격리")
    return p.parse_args()


def main() -> None:
    args = parse_args()

    tiers = [t.strip() for t in args.tiers.split(",") if t.strip()]
    for t in tiers:
        if t not in TIERS:
            print(f"[ERROR] 알 수 없는 티어: {t}. 가능: {list(TIERS)}", file=sys.stderr)
            sys.exit(1)

    spark = create_spark_session("weather-kafka-consumer")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", str(args.shuffle_partitions))

    print("=" * 62)
    print("Weather Kafka Consumer Started (동적 스키마 / tier 헤더 우선)")
    print(f"bootstrap             = {args.bootstrap_servers}")
    print(f"tiers (fallback)      = {tiers}")
    print(f"schema_registry_path  = {args.schema_registry_path}")
    print(f"quarantine_path       = {args.quarantine_path}")
    print("=" * 62)

    # ---- 스키마 레지스트리 준비 ----
    init_schema_registry(spark, args.schema_registry_path)
    registry = load_schema_registry(spark, args.schema_registry_path)
    registry_state = {"registry": registry}
    print(f"[Initialize] 로드된 스키마 레지스트리: {registry}")

    # ---- Delta 테이블 사전 생성 (레지스트리에 아는 게 있으면 그 스키마로, 없으면 최소 스키마로) ----
    for t in tiers:
        try:
            schema = build_full_schema_from_registry(t, registry)
            init_delta_table(spark, TIERS[t]["data_path"], schema, PARTITION_COL, f"{t} data")
        except Exception as exc:
            print(f"[WARN] {t} 테이블 사전 생성 실패(무시하고 진행): {exc}")

    try:
        init_delta_table(
            spark, args.quarantine_path, build_quarantine_schema(), "tier", "quarantine",
        )
    except Exception as exc:
        print(f"[WARN] quarantine 테이블 사전 생성 실패(무시하고 진행): {exc}")

    queries = []

    for t in tiers:
        raw_df = build_raw_tier_stream(spark, t, args)

        txn_generation = get_or_create_txn_generation(spark, TIERS[t]["checkpoint"])

        q = (
            raw_df.writeStream
            .foreachBatch(
                lambda df, bid, _t=t, _g=txn_generation: process_and_write_batch(
                    df, bid, _t, args, registry_state, _g
                )
            )
            .option("checkpointLocation", TIERS[t]["checkpoint"])
            .trigger(processingTime=args.processing_time)
            .queryName(f"weather-{t}")
            .start()
        )
        queries.append(q)
        print(f"[Started] weather-{t} stream (정상/격리 통합 처리, txn_generation={txn_generation})")

    print(f"All {len(queries)} streaming queries started.")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()