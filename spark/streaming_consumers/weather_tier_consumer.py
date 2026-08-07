#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Weather Kafka Consumer -> Ceph Object Storage (Delta Lake)
Spark Structured Streaming 기반 (동적 스키마 / tier 헤더 우선 / 무손실 적재)
# CI/CD 파이프라인 테스트 - 2026-08-07         
=========================================================================
[설계 원칙] 데이터 무결성 - 들어온 데이터는 어떤 형태든 반드시 적재된다
=========================================================================
 1) 신규 컬럼            -> 컬럼 추가 후 적재
 2) 기존 컬럼(동일 타입) -> 해당 컬럼에 적재
 3) 기존 컬럼(다른 타입) -> 별도 물리 컬럼으로 분리 적재 (예: amount / amount__string)
 4) meta 헤더를 먼저 읽고, meta의 key를 기준으로 value(JSON 본문)의
    "상위 뎁스" 필드를 매칭해서 적재한다. 중첩 구조는 JSON 문자열로 보존한다.
 5) 자연키(clct_job_id) 유무는 적재 여부와 무관하다. 검증 로직 없음.

[핵심 구현 전략] struct 파싱 -> map 파싱 전환
 기존: from_json(value, ArrayType(StructType))
   - 스키마에 없는 필드는 조용히 유실
   - 같은 컬럼명에 다른 타입이 오면 StructType 구성 자체가 불가 -> 격리
   - meta 조합마다 별도 파싱 필요 -> 배치당 Spark job 폭증

 변경: from_json(value, ArrayType(MapType(String, String)))
   - 상위 뎁스의 모든 key/value를 확보 (중첩 값은 JSON 문자열로 자동 직렬화)
   - 추출 키(logical name)와 저장 컬럼명(physical name)이 분리되므로
     동일 컬럼명 + 다른 타입을 서로 다른 물리 컬럼으로 자유롭게 라우팅 가능
   - 배치 전체를 한 번만 파싱하면 됨 (meta 그룹별 재파싱 불필요)

[유실 방지 장치]
   _raw_value          : 원본 payload 보존 (--no-preserve-raw로 해제 가능)
   _unmapped_fields    : meta에 선언되지 않은 상위 뎁스 필드를 JSON으로 보존
   _cast_failed_fields : 타입 캐스팅 실패로 null이 된 필드명 목록
   _meta_status        : meta 헤더 상태 (OK / MISSING / INVALID_JSON / KEY_COLLISION)
   _parse_status       : 본문 파싱 상태 (OK / EMPTY_OBJECT / UNPARSEABLE)
   _key_collision      : 상위 뎁스 key가 소문자 정규화 과정에서 충돌했는지 여부

[격리(quarantine)의 축소]
   격리는 "삭제"가 아니라 "다른 테이블로의 보존"이지만, 무결성 원칙에 따라
   레코드 단위 격리는 전부 제거했다. 남은 격리 사유는 라우팅 이상 1건뿐이다.
     - TIER_HEADER_MISMATCH: tier 헤더가 구독 토픽과 달라 이 스트림이 목적지를
       판단할 수 없는 경우. 크로스 라우팅을 하지 않는다는 기존 설계를 유지하되,
       데이터는 quarantine 테이블에 원본 그대로 보존된다.
"""

import argparse
import datetime
import json
import logging
import os
import sys
import threading
import time
import uuid
from collections import OrderedDict, defaultdict

from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql.functions import (
    array,
    coalesce,
    col,
    current_timestamp,
    element_at,
    explode_outer,
    from_json,
    lit,
    lower,
    map_filter,
    map_keys,
    size,
    to_date,
    to_json,
    transform_keys,
    trim,
    udf,
    when,
)
from pyspark.sql.functions import filter as array_filter
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from delta.tables import DeltaTable

# 동시성 충돌 예외를 문자열 매칭이 아니라 실제 타입으로 판별하기 위한 import.
# str(exc)가 클래스명을 포함한다는 보장이 없어서(실측 결과 포함하지 않았다),
# 문자열 키워드 매칭은 오탐/누락 둘 다 발생할 수 있다. isinstance가 정확하다.
try:
    from delta.exceptions import (
        ConcurrentAppendException,
        ConcurrentDeleteReadException,
        ConcurrentDeleteDeleteException,
        MetadataChangedException,
        ProtocolChangedException,
        ConcurrentTransactionException,
    )
    _DELTA_CONCURRENCY_EXCEPTIONS = (
        ConcurrentAppendException,
        ConcurrentDeleteReadException,
        ConcurrentDeleteDeleteException,
        MetadataChangedException,
        ProtocolChangedException,
        ConcurrentTransactionException,
    )
except ImportError:
    # 구버전 delta-spark 등으로 이 모듈이 없는 경우, 문자열 매칭으로 폴백한다.
    _DELTA_CONCURRENCY_EXCEPTIONS = ()


# =========================================================
# 로깅
# =========================================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [%(threadName)s] %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("weather-consumer")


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

DEFAULT_SCHEMA_REGISTRY_PATH = os.environ.get(
    "WEATHER_SCHEMA_REGISTRY_PATH", "s3a://weather-schema-registry/registry/"
)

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

# 파티션 키 후보 (logical name 기준, 소문자).
# 레코드 종류(job/edge/node 등)마다 날짜 컬럼이 달라서 우선순위 coalesce를 쓴다.
# 타입 변형으로 물리 컬럼이 여러 개일 수 있으므로 변형 전체를 훑는다.
PARTITION_SOURCE_CANDIDATES = ["last_run_dt", "reg_dt", "mdfcn_dt"]
PARTITION_COL = "run_date"

# Kafka 소스 + 헤더에서 뽑는 계보(lineage) 컬럼
LINEAGE_COLS = [
    "trace_id", "tier_header", "kafka_key", "kafka_topic", "kafka_partition",
    "kafka_offset", "kafka_timestamp", "source", "record_index", "record_count",
]

# 남은 격리 사유는 전부 "이 스트림이 목적지를 판단할 수 없는 라우팅 이상"이다.
# Mesh가 tier를 명시해서 보내므로 정상 운영 중에는 셋 다 0이어야 한다.
# 0이 아니면 생산자 측 회귀 신호이므로 알람 대상이다.
REASON_TIER_MISMATCH = "TIER_HEADER_MISMATCH"   # TIERS에 있는 값이지만 구독 토픽과 다름
REASON_TIER_UNKNOWN = "TIER_HEADER_UNKNOWN"     # TIERS에 없는 값 (예: 오타 "BRONZ")
REASON_TIER_MISSING = "TIER_HEADER_MISSING"     # tier 헤더 자체가 없음

# meta / 파싱 상태 값 (격리 사유가 아니라, 적재된 행에 붙는 진단 플래그)
META_STATUS_OK = "OK"
META_STATUS_MISSING = "META_MISSING"
META_STATUS_INVALID_JSON = "META_INVALID_JSON"
META_STATUS_KEY_COLLISION = "META_KEY_COLLISION"

PARSE_STATUS_OK = "OK"
PARSE_STATUS_EMPTY = "EMPTY_OBJECT"
PARSE_STATUS_UNPARSEABLE = "UNPARSEABLE"

# 타입 변형 컬럼 구분자. amount(long) 다음에 온 amount(string) -> amount__string
TYPE_VARIANT_SEPARATOR = "__"


# =========================================================
# meta 헤더 타입 문자열 -> Spark 타입 매핑
# =========================================================
TYPE_NAME_MAP = {
    "long": LongType(),
    "int": IntegerType(),
    "integer": IntegerType(),
    "number": DoubleType(),      # Mesh의 "Number" - int/float 구분 없음 -> Double 통일
    "string": StringType(),
    "text": StringType(),
    "double": DoubleType(),
    "float": DoubleType(),
    "timestamp": TimestampType(),
    "datetime": TimestampType(), # Mesh의 "Datetime"
    "date": DateType(),
    "boolean": BooleanType(),
}

UNKNOWN_TYPE_FALLBACK = "string"


def normalize_type_name(type_name) -> str:
    """알 수 없는 타입은 string으로 강등한다.
    무결성 원칙상 '모르는 타입'이라고 격리하지 않고, 원문 그대로 담을 수 있는
    string으로 받아서 하류에서 해석하게 한다."""
    t = str(type_name).strip().lower()
    if t not in TYPE_NAME_MAP:
        logger.warning("알 수 없는 meta 타입 '%s' -> '%s'로 대체", type_name, UNKNOWN_TYPE_FALLBACK)
        return UNKNOWN_TYPE_FALLBACK
    return t


def resolve_spark_type(type_name: str):
    return TYPE_NAME_MAP.get(str(type_name).strip().lower(), StringType())


# =========================================================
# 컬럼명 정규화
#   logical name : JSON/meta의 원본 키를 소문자+trim 한 값 (추출 키로 사용)
#   physical name: Delta에 실제로 저장되는 컬럼명 (금지문자 치환 + 타입 변형 접미사)
#
#   map 파싱으로 전환하면서 추출 키와 저장 컬럼명이 분리되었기 때문에,
#   physical name을 마음대로 가공해도 매칭이 깨지지 않는다.
#   (기존 struct 파싱에서는 필드명을 바꾸면 from_json 매칭이 깨졌다)
# =========================================================
DELTA_FORBIDDEN_CHARS = " ,;{}()\n\t="


def normalize_key(name) -> str:
    return str(name).strip().lower()


def sanitize_column_name(name: str) -> str:
    """Delta 금지문자만 치환한다.
    주의: 연속 언더스코어를 접는 처리는 넣지 않는다. TYPE_VARIANT_SEPARATOR('__')가
    망가지기 때문이다."""
    out = str(name)
    for ch in DELTA_FORBIDDEN_CHARS:
        out = out.replace(ch, "_")
    out = out.strip("_")
    return out or "unknown"


PARTITION_SOURCE_CANDIDATES = [normalize_key(c) for c in PARTITION_SOURCE_CANDIDATES]


# =========================================================
# 진단/시스템 컬럼 (물리 컬럼명 충돌 방지를 위해 예약)
# =========================================================
SYSTEM_COLS = [
    "_raw_value", "_unmapped_fields", "_cast_failed_fields",
    "_meta_status", "_parse_status", "_key_collision",
]
RESERVED_COLUMN_NAMES = set(LINEAGE_COLS) | set(SYSTEM_COLS) | {
    PARTITION_COL, "ingested_at", "_fields", "_record_raw", "meta_norm", "meta_header",
    "raw_value",
}


# =========================================================
# meta 헤더 정규화
# =========================================================
META_INVALID_SENTINEL = "__INVALID__"
META_KEY_COLLISION_SENTINEL = "__KEY_COLLISION__"


def _normalize_meta_json(meta_str):
    """meta 헤더를 canonical JSON 문자열로 정규화 (그룹핑 키로 사용).
    key/value 모두 소문자+trim. 소문자화 후 키가 겹치는데 타입이 다르면
    어느 쪽을 믿을지 알 수 없으므로 충돌 sentinel을 반환한다.
    (충돌해도 격리하지 않는다. 해당 행은 meta 없이 취급되고 모든 필드가
     _unmapped_fields에 원문 그대로 보존된다)"""
    if meta_str is None:
        return None
    try:
        parsed = json.loads(meta_str)
    except Exception:
        return META_INVALID_SENTINEL
    if not isinstance(parsed, dict):
        return META_INVALID_SENTINEL

    normalized = {}
    for raw_key, raw_val in parsed.items():
        key = normalize_key(raw_key)
        val = str(raw_val).strip().lower()
        if key in normalized and normalized[key] != val:
            return META_KEY_COLLISION_SENTINEL
        normalized[key] = val
    return json.dumps(normalized, sort_keys=True, ensure_ascii=False)


normalize_meta_udf = udf(_normalize_meta_json, StringType())


# =========================================================
# 스키마 레지스트리
#   (tier, logical_name, col_type) -> physical_name 매핑을 영속화한다.
#   물리 컬럼명이 재기동마다 달라지면 테이블이 오염되므로 반드시 영속화가 필요하다.
# =========================================================
#   registered_at은 '최초 등록 시각'이며 갱신되지 않는다. 이 값의 순서가
#   "먼저 등록된 타입이 평문 컬럼명을 갖는다"는 규칙을 재기동 후에도 재현시키므로,
#   나중에 덮어쓰면 물리 컬럼명 배정 규칙 자체가 흔들린다.
REGISTRY_SCHEMA = StructType([
    StructField("tier", StringType(), False),
    StructField("logical_name", StringType(), False),
    StructField("col_type", StringType(), False),
    StructField("physical_name", StringType(), False),
    StructField("registered_at", TimestampType(), True),
])


def init_schema_registry(spark: SparkSession, path: str) -> None:
    try:
        DeltaTable.forPath(spark, path)
        logger.info("[Initialize] schema registry already exists at %s", path)
    except Exception:
        empty = spark.createDataFrame([], REGISTRY_SCHEMA)
        empty.write.format("delta").mode("overwrite").save(path)
        logger.info("[Initialize] schema registry created at %s", path)


def load_schema_registry(spark: SparkSession, path: str) -> dict:
    """{tier: {logical: OrderedDict(type -> physical)}} 형태로 로드.
    registered_at 순으로 정렬해서 '먼저 등록된 타입이 평문 컬럼명을 갖는다'는
    규칙이 재기동 후에도 재현되게 한다."""
    registry: dict = {}
    df = spark.read.format("delta").load(path)

    # [가드] 이 경로에 구버전 스키마의 레지스트리 테이블이 이미 존재하면,
    # PySpark의 기본 KeyError 대신 원인과 해결법을 바로 알 수 있는 메시지로 실패시킨다.
    # (예: col_name/updated_at 체계로 만들어진 테이블 위에 logical_name/physical_name/
    #  registered_at 체계의 코드를 올렸을 때)
    expected_cols = {f.name for f in REGISTRY_SCHEMA.fields}
    actual_cols = set(df.columns)
    if not expected_cols.issubset(actual_cols):
        missing = sorted(expected_cols - actual_cols)
        raise RuntimeError(
            f"스키마 레지스트리 테이블({path})의 컬럼이 코드가 기대하는 것과 다릅니다. "
            f"누락된 컬럼: {missing} / 실제 컬럼: {sorted(actual_cols)}. "
            f"구버전 코드가 만든 테이블일 가능성이 높습니다. 해당 경로를 비우고 "
            f"재기동해서 현재 REGISTRY_SCHEMA로 재생성하세요."
        )

    rows = sorted(
        df.collect(),
        key=lambda r: (
            r["tier"],
            r["logical_name"],
            r["registered_at"] or datetime.datetime.min.replace(tzinfo=datetime.timezone.utc),
        ),
    )
    for row in rows:
        tier_map = registry.setdefault(row["tier"], {})
        variants = tier_map.setdefault(normalize_key(row["logical_name"]), OrderedDict())
        variants[normalize_type_name(row["col_type"])] = row["physical_name"]
    return registry


def upsert_schema_registry(spark: SparkSession, path: str, rows: list, max_retries: int = 6) -> None:
    """rows: [(tier, logical, col_type, physical), ...]"""
    if not rows:
        return

    # tz-aware UTC를 쓴다. naive datetime을 넣으면 Spark가 세션 타임존 기준으로
    # 해석하므로, 세션 타임존을 UTC 외의 값으로 바꾸는 순간 등록 시각이 어긋난다.
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    update_df = spark.createDataFrame(
        [
            Row(tier=t, logical_name=lg, col_type=ty, physical_name=ph,
                registered_at=now_utc)
            for t, lg, ty, ph in rows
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
                    "tgt.tier = src.tier AND tgt.logical_name = src.logical_name "
                    "AND tgt.col_type = src.col_type",
                )
                # whenMatchedUpdate 없음 (의도적).
                # (tier, logical, type) -> physical 매핑은 한 번 확정되면 불변이어야 한다.
                # 이미 그 이름으로 적재된 데이터가 있는데 이름을 갱신하면 기존 행이
                # 고아가 되기 때문이다. 이미 등록된 조합은 그대로 두고 넘어간다.
                .whenNotMatchedInsertAll()
                .execute()
            )
            return
        except Exception as exc:
            last_exc = exc
            msg = str(exc)

            # 1순위: 실제 예외 타입으로 판별 (정확함).
            # 2순위: 위 import가 실패했을 때만 문자열 폴백 (부정확할 수 있음을 인지하고 사용).
            #        아래 목록은 클래스명이 메시지 본문에 그대로 나온다는 보장이 없어
            #        문자열 매칭만으로는 놓칠 수 있다 (이번 장애가 그 사례였다).
            if _DELTA_CONCURRENCY_EXCEPTIONS:
                is_conflict = isinstance(exc, _DELTA_CONCURRENCY_EXCEPTIONS)
            else:
                is_conflict = any(
                    keyword in msg
                    for keyword in (
                        "ConcurrentAppendException",
                        "ConcurrentDeleteReadException",
                        "ConcurrentDeleteDeleteException",
                        "MetadataChangedException",
                        "ProtocolChangedException",
                        "ConcurrentTransactionException",
                        # 실측 메시지 본문 기준 폴백 키워드
                        "concurrent update",
                        "Please try the operation again",
                    )
                )

            if not is_conflict:
                raise
            wait_s = min(2 ** attempt, 15)
            logger.warning(
                "schema registry MERGE 동시성 충돌 (attempt %d/%d) -> %ds 후 재시도: %s",
                attempt, max_retries, wait_s, msg[:200],
            )
            time.sleep(wait_s)

    raise RuntimeError(f"schema registry upsert 재시도({max_retries}회) 초과: {last_exc}")


# =========================================================
# 물리 컬럼명 결정
# =========================================================
def _collect_used_physical_names(variants_by_logical: dict) -> set:
    return {ph for variants in variants_by_logical.values() for ph in variants.values()}


def resolve_physical_name(variants_by_logical: dict, logical: str, col_type: str):
    """(logical, type) -> physical 결정. 반환: (physical, is_new)

    규칙:
      - 해당 (logical, type)이 이미 등록돼 있으면 그대로 재사용
      - logical의 첫 타입이면 평문 이름 사용            : amount
      - 같은 logical에 다른 타입이 추가되면 접미사 부여 : amount__string
      - 만에 하나 이름이 이미 점유돼 있으면 _2, _3 ... 으로 회피
    """
    existing = variants_by_logical.get(logical)
    if existing and col_type in existing:
        return existing[col_type], False

    if not existing:
        candidate = sanitize_column_name(logical)
    else:
        candidate = sanitize_column_name(f"{logical}{TYPE_VARIANT_SEPARATOR}{col_type}")

    used = _collect_used_physical_names(variants_by_logical) | RESERVED_COLUMN_NAMES
    base, idx = candidate, 2
    while candidate in used:
        candidate = f"{base}_{idx}"
        idx += 1
    return candidate, True


def merge_meta_into_variants(variants_by_logical: dict, tier: str, meta: dict):
    """meta 하나를 레지스트리에 병합한다. 순수 함수 (공유 상태를 직접 건드리지 않음).

    반환:
      new_variants : 병합된 {logical: OrderedDict(type -> physical)}
      upserts      : [(tier, logical, type, physical), ...] 영속화 대상
      mapping      : 이 meta 기준 {logical: (physical, type)} - 컬럼식 생성에 사용
    """
    new_variants = {lg: OrderedDict(v) for lg, v in variants_by_logical.items()}
    upserts, mapping = [], {}

    for raw_logical, raw_type in sorted(meta.items()):
        logical = normalize_key(raw_logical)
        col_type = normalize_type_name(raw_type)
        physical, is_new = resolve_physical_name(new_variants, logical, col_type)
        if is_new:
            is_variant = bool(new_variants.get(logical))
            new_variants.setdefault(logical, OrderedDict())[col_type] = physical
            upserts.append((tier, logical, col_type, physical))
            logger.info(
                "[SchemaRegistry:%s] 컬럼 등록: %s (%s) -> 물리컬럼 %s%s",
                tier, logical, col_type, physical,
                " [동일 컬럼명 타입 변형 -> 별도 컬럼 분리]" if is_variant else "",
            )
        mapping[logical] = (physical, col_type)

    return new_variants, upserts, mapping


def build_default_mapping(variants_by_logical: dict) -> dict:
    """meta 헤더가 없거나 못 쓰는 행을 위한 기본 매핑.
    logical별로 '평문 이름을 가진 변형'을 우선 쓰고, 없으면 첫 등록 변형을 쓴다."""
    mapping = {}
    for logical, variants in variants_by_logical.items():
        plain = sanitize_column_name(logical)
        chosen = None
        for col_type, physical in variants.items():
            if physical == plain:
                chosen = (physical, col_type)
                break
        if chosen is None and variants:
            first_type, first_physical = next(iter(variants.items()))
            chosen = (first_physical, first_type)
        if chosen:
            mapping[logical] = chosen
    return mapping


# =========================================================
# 스키마 레지스트리 상태 (스레드 안전)
#   bronze/silver/gold 세 개의 foreachBatch 콜백이 동일 driver 프로세스의
#   서로 다른 스레드에서 동시에 실행될 수 있으므로,
#   "읽기 -> 병합 -> 영속화 -> 커밋" 구간을 tier 단위로 직렬화한다.
# =========================================================
class SchemaRegistryState:
    def __init__(self, registry: dict):
        self._registry = {
            t: {lg: OrderedDict(v) for lg, v in cols.items()}
            for t, cols in (registry or {}).items()
        }
        self._global_lock = threading.RLock()
        self._tier_locks = {}
        # [버그 수정] 스키마 레지스트리는 tier가 컬럼일 뿐, bronze/silver/gold가
        # 물리적으로 같은 (파티션도 안 된) Delta 테이블 하나를 공유한다.
        # 그런데 tier_lock()은 tier별로 분리된 락이라, 세 스트림이 동시에 새 컬럼을
        # 등록하면 서로 다른 락을 들고도 같은 테이블에 동시 MERGE를 시도해
        # ConcurrentAppendException으로 죽는다 (실제로 발생함, 07:38:08 장애).
        # 실제 Delta MERGE 호출은 이 전역 락으로 감싸서, 이 드라이버 프로세스
        # 안에서는 어떤 순간에도 registry 테이블에 커밋 중인 스레드가 하나만
        # 있도록 강제한다. 그러면 애초에 충돌이 발생하지 않는다.
        self._write_lock = threading.RLock()

    def tier_lock(self, tier: str) -> threading.RLock:
        with self._global_lock:
            if tier not in self._tier_locks:
                self._tier_locks[tier] = threading.RLock()
            return self._tier_locks[tier]

    def write_lock(self) -> threading.RLock:
        """실제 Delta MERGE(물리 쓰기) 전용 락. tier_lock과 별개이며 tier 무관하게 전역이다."""
        return self._write_lock

    def get_variants(self, tier: str) -> dict:
        with self._global_lock:
            return {lg: OrderedDict(v) for lg, v in self._registry.get(tier, {}).items()}

    def commit_variants(self, tier: str, variants: dict) -> None:
        with self._global_lock:
            self._registry[tier] = {lg: OrderedDict(v) for lg, v in variants.items()}

    def snapshot(self) -> dict:
        with self._global_lock:
            return {
                t: {lg: OrderedDict(v) for lg, v in cols.items()}
                for t, cols in self._registry.items()
            }


# =========================================================
# txn 세대(generation) id
# =========================================================
def _hadoop_path_exists(spark: SparkSession, path: str) -> bool:
    jvm = spark.sparkContext._jvm
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    uri = jvm.java.net.URI(path)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, hadoop_conf)
    return bool(fs.exists(jvm.org.apache.hadoop.fs.Path(path)))


def get_or_create_txn_generation(spark: SparkSession, checkpoint_path: str) -> str:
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
            logger.info("[Initialize] txn generation 기존 값 사용: %s -> %s", marker_path, gen)
            return gen

        raise RuntimeError(f"txn generation 마커가 존재하지만 내용이 비어 있습니다: {marker_path}")

    gen = uuid.uuid4().hex
    spark.createDataFrame([(gen,)], ["generation"]).coalesce(1).write.mode("overwrite").text(marker_path)
    logger.info("[Initialize] txn generation 신규 발급: %s -> %s", marker_path, gen)
    return gen


# =========================================================
# tier 식별 (헤더 1순위)
# =========================================================
def classify_tier_header(tier_header, subscribed_tier: str, allow_missing: bool):
    """tier 헤더를 분류한다. 반환: None(정상) 또는 격리 사유 문자열.

    기존 구현은 TIERS에 없는 값을 만나면 구독 토픽으로 조용히 폴백했다.
    그 결과 "BRONZ" 같은 오타가 폴백값과 같아지면서 불일치 검사를 그대로
    통과해 정상 취급되는 구멍이 있었다. tier 헤더를 1순위로 신뢰하는 설계라면
    '해석할 수 없는 헤더'도 라우팅 이상으로 다뤄야 일관된다.
    """
    if not tier_header or not str(tier_header).strip():
        # Mesh는 항상 tier를 보내므로 헤더 부재도 이상 신호로 본다.
        # 구 동작(구독 토픽으로 폴백)이 필요하면 --allow-missing-tier-header 사용.
        return None if allow_missing else REASON_TIER_MISSING

    normalized = str(tier_header).strip().lower()
    if normalized not in TIERS:
        return REASON_TIER_UNKNOWN
    if normalized != subscribed_tier:
        return REASON_TIER_MISMATCH
    return None


# =========================================================
# SparkSession
# =========================================================
def create_spark_session(app_name: str, session_timezone: str) -> SparkSession:
    """
    spark.sql.session.timeZone 은 SQL 세션 conf라서 쿼리 플랜과 함께 executor로
    전파된다. 즉 driver에서 한 번만 지정하면 되고, executor JVM의 TZ를 따로
    맞출 필요가 없다. 운영에서는 spark-submit --conf 또는 SparkApplication CRD의
    sparkConf에 넣는 것을 권장한다.

    주의: getOrCreate()가 이미 존재하는 세션을 반환하면 builder의 .config()는
    무시된다. 그래서 생성 직후 spark.conf.set()으로 한 번 더 확정한다 (main 참고).

    이 값은 문자열 -> timestamp 캐스팅과 to_date() 결과, 즉 run_date 파티션 경계를
    직접 좌우한다. 운영 중 변경하면 같은 시각의 레코드가 다른 파티션으로 들어가므로
    한 번 정하면 바꾸지 않는 것을 전제로 한다.
    """
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.session.timeZone", session_timezone)
        .config("spark.sql.caseSensitive", "false")
        # 상위 뎁스 key를 소문자로 정규화할 때 중복이 생겨도 예외 대신 마지막 값을
        # 취하도록 한다. 충돌 사실은 _key_collision 플래그로 남고, 원본은 _raw_value에
        # 보존되므로 데이터가 사라지지 않는다.
        .config("spark.sql.mapKeyDedupPolicy", "LAST_WIN")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.databricks.delta.properties.defaults.autoOptimize.optimizeWrite", "true")
        .config("spark.databricks.delta.properties.defaults.autoOptimize.autoCompact", "true")
        .config("spark.databricks.delta.maxCommitAttempts", "30")
        .config("spark.hadoop.fs.s3a.create.conditional.enabled", "true")
        .getOrCreate()
    )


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

    return (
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
        .withColumn("tier_header", get_tier(col("headers")))
        .withColumn("meta_header", get_meta(col("headers")))
        .withColumn("meta_norm", normalize_meta_udf(col("meta_header")))
        .withColumn("source", get_source(col("headers")))
        .withColumn("record_index", get_record_index(col("headers")))
        .withColumn("record_count", get_record_count(col("headers")))
        .drop("headers")
    )


# =========================================================
# 마이크로배치 처리
# =========================================================
def process_and_write_batch(
    raw_batch_df: DataFrame,
    batch_id: int,
    subscribed_tier: str,
    args: argparse.Namespace,
    registry_state: SchemaRegistryState,
    txn_generation: str,
) -> None:
    raw_batch_df.persist()
    try:
        total = raw_batch_df.count()
        if total == 0:
            return
        logger.info("[%s Batch %s] 수신 건수 = %d", subscribed_tier.upper(), batch_id, total)

        spark = raw_batch_df.sparkSession

        # ---- (1) 배치 안의 (tier_header, meta) 조합 파악: Spark action 1회 ----
        pairs = raw_batch_df.select("tier_header", "meta_norm").distinct().collect()

        # tier 헤더 값별로 이상 사유를 판정한다.
        # 같은 헤더 값이 여러 meta와 함께 나타나도 사유는 하나로 확정된다.
        anomaly_by_header = {}
        meta_norms = set()
        for p in pairs:
            th, mn = p["tier_header"], p["meta_norm"]
            reason = classify_tier_header(th, subscribed_tier, args.allow_missing_tier_header)
            if reason is None:
                meta_norms.add(mn)
            else:
                anomaly_by_header[th] = reason

        # ---- (2) 라우팅 이상분 분리 (유일하게 남은 격리) ----
        main_df = raw_batch_df
        if anomaly_by_header:
            cond = None
            reason_expr = None
            for th, reason in anomaly_by_header.items():
                c = col("tier_header").eqNullSafe(lit(th))
                cond = c if cond is None else (cond | c)
                reason_expr = (
                    when(c, lit(reason)) if reason_expr is None
                    else reason_expr.when(c, lit(reason))
                )
            reason_expr = reason_expr.otherwise(lit(REASON_TIER_UNKNOWN))

            logger.warning(
                "[%s Batch %s] tier 헤더 이상 %s -> quarantine 보존 (크로스 라우팅 없음)",
                subscribed_tier.upper(), batch_id,
                {str(k): v for k, v in anomaly_by_header.items()},
            )
            write_quarantine_batch(
                raw_batch_df.filter(cond).select(
                    lit(subscribed_tier.upper()).alias("tier"),
                    reason_expr.alias("reason"),
                    col("raw_value").alias("original"),
                    col("meta_header"),
                    *LINEAGE_COLS,
                ),
                batch_id, subscribed_tier, args, txn_generation,
            )
            # eqNullSafe는 항상 non-null boolean을 돌려주므로 ~cond가 null로 새지 않는다.
            main_df = raw_batch_df.filter(~cond)

        if not meta_norms:
            return

        # ---- (3) 레지스트리 병합 (tier 락 안에서 원자적으로) ----
        # meta 그룹 수가 많아도 여기서 발생하는 건 driver 메모리 연산뿐이고,
        # Delta MERGE는 배치당 최대 1회로 묶인다.
        group_plans = []
        all_upserts = []

        with registry_state.tier_lock(subscribed_tier):
            variants = registry_state.get_variants(subscribed_tier)

            for mn in sorted(meta_norms, key=lambda x: (x is not None, x or "")):
                if mn is None:
                    meta_status, meta_dict = META_STATUS_MISSING, None
                elif mn == META_INVALID_SENTINEL:
                    meta_status, meta_dict = META_STATUS_INVALID_JSON, None
                elif mn == META_KEY_COLLISION_SENTINEL:
                    meta_status, meta_dict = META_STATUS_KEY_COLLISION, None
                else:
                    meta_status, meta_dict = META_STATUS_OK, json.loads(mn)

                if meta_dict:
                    variants, upserts, mapping = merge_meta_into_variants(
                        variants, subscribed_tier, meta_dict
                    )
                    all_upserts.extend(upserts)
                else:
                    # meta를 못 쓰는 행: 알려진 컬럼은 기본 변형으로 매칭하고,
                    # 나머지는 전부 _unmapped_fields에 원문 보존한다.
                    mapping = build_default_mapping(variants)
                    logger.warning(
                        "[%s Batch %s] meta 상태=%s -> 기존 스키마로 best-effort 매칭, "
                        "미매칭 필드는 _unmapped_fields에 보존",
                        subscribed_tier.upper(), batch_id, meta_status,
                    )

                group_plans.append({
                    "meta_norm": mn,
                    "meta_status": meta_status,
                    "mapping": mapping,
                })

            # 영속화 성공 후에만 인메모리 커밋.
            # 실패 시 예외를 올려 마이크로배치를 재시도하게 한다. 물리 컬럼명이
            # 영속화되지 않은 채로 적재하면 재기동 시 컬럼명이 어긋나 테이블이
            # 오염되므로, 여기서는 '적재하지 않고 재시도'가 무결성에 더 안전하다.
            #
            # [버그 수정] 실제 물리 쓰기(Delta MERGE)만 전역 write_lock으로 감싼다.
            # tier_lock은 이미 바깥에서 잡고 있지만, 그건 이 tier의 인메모리 variants
            # 일관성만 지켜줄 뿐, 물리적으로 같은 Delta 테이블에 쓰는 다른 tier
            # 스레드와의 충돌은 막지 못한다 (07:38:08 장애의 원인).
            if all_upserts:
                with registry_state.write_lock():
                    upsert_schema_registry(spark, args.schema_registry_path, all_upserts)
            registry_state.commit_variants(subscribed_tier, variants)

        # ---- (4) 본문 파싱: 배치 전체를 단 한 번만 ----
        map_type = MapType(StringType(), StringType())
        parsed_array = coalesce(
            from_json(col("raw_value"), ArrayType(map_type)),   # 배열 payload
            array(from_json(col("raw_value"), map_type)),       # 단일 오브젝트 payload
        )

        exploded = (
            main_df
            .withColumn("_record_raw", explode_outer(parsed_array))
            .withColumn("_fields", transform_keys(col("_record_raw"), lambda k, v: lower(trim(k))))
        )

        # ---- (5) 물리 컬럼별 조건식 구성 ----
        # physical은 (logical, type)로 유일하게 결정되므로, 한 physical에 붙는
        # 모든 분기는 동일 타입을 갖는다.
        col_branches = defaultdict(list)
        for plan in group_plans:
            cond = col("meta_norm").eqNullSafe(lit(plan["meta_norm"]))
            for logical, (physical, col_type) in plan["mapping"].items():
                col_branches[physical].append((cond, logical, col_type))

        select_exprs = [col(c) for c in LINEAGE_COLS]

        for physical, branches in sorted(col_branches.items()):
            spark_type = resolve_spark_type(branches[0][2])
            expr = None
            for cond, logical, _t in branches:
                value = element_at(col("_fields"), lit(logical)).cast(spark_type)
                expr = when(cond, value) if expr is None else expr.when(cond, value)
            select_exprs.append(
                expr.otherwise(lit(None).cast(spark_type)).alias(physical)
            )

        # ---- (6) 무결성 보조 컬럼 ----
        select_exprs.append(
            _group_case(group_plans, _unmapped_expr, lit(None).cast(StringType()))
            .alias("_unmapped_fields")
        )
        select_exprs.append(
            _group_case(group_plans, _cast_failed_expr, array().cast("array<string>"))
            .alias("_cast_failed_fields")
        )
        select_exprs.append(
            _group_case(
                group_plans,
                lambda plan: lit(plan["meta_status"]),
                lit(META_STATUS_MISSING),
            ).alias("_meta_status")
        )
        select_exprs.append(
            when(col("_fields").isNull(), lit(PARSE_STATUS_UNPARSEABLE))
            .when(size(map_keys(col("_fields"))) == 0, lit(PARSE_STATUS_EMPTY))
            .otherwise(lit(PARSE_STATUS_OK))
            .alias("_parse_status")
        )
        select_exprs.append(
            when(col("_record_raw").isNull(), lit(False))
            .otherwise(size(map_keys(col("_record_raw"))) != size(map_keys(col("_fields"))))
            .alias("_key_collision")
        )
        if args.preserve_raw:
            select_exprs.append(col("raw_value").alias("_raw_value"))

        projected = exploded.select(*select_exprs)

        # ---- (7) 파티션 컬럼 ----
        projected = (
            projected
            .withColumn(PARTITION_COL, _build_partition_expr(variants, projected.columns))
            .withColumn("ingested_at", current_timestamp())
        )

        write_tier_batch(projected, batch_id, subscribed_tier, args, txn_generation)

    finally:
        raw_batch_df.unpersist()


def _group_case(group_plans: list, expr_fn, default_expr):
    """meta 그룹별로 달라지는 컬럼식을 when 체인으로 묶는다."""
    expr = None
    for plan in group_plans:
        cond = col("meta_norm").eqNullSafe(lit(plan["meta_norm"]))
        branch = expr_fn(plan)
        expr = when(cond, branch) if expr is None else expr.when(cond, branch)
    return default_expr if expr is None else expr.otherwise(default_expr)


def _unmapped_expr(plan: dict):
    """meta에 선언되지 않은 상위 뎁스 필드를 JSON으로 보존한다.
    이 컬럼 덕분에 '스키마에 없는 필드가 조용히 사라지는' 경우가 없다."""
    known = list(plan["mapping"].keys())
    leftovers = (
        col("_fields") if not known
        else map_filter(col("_fields"), lambda k, v: ~k.isin(known))
    )
    return (
        when(col("_fields").isNull(), lit(None).cast(StringType()))
        .when(size(map_keys(leftovers)) == 0, lit(None).cast(StringType()))
        .otherwise(to_json(leftovers))
    )


def _cast_failed_expr(plan: dict):
    """원본 값은 있는데 타입 캐스팅 결과가 null이 된 필드명 목록.
    값 자체는 _raw_value로 복구 가능하므로, 여기서는 '어떤 필드가 타입 불일치인지'를
    관측 가능하게 남기는 데 집중한다."""
    mapping = plan["mapping"]
    if not mapping:
        return array().cast("array<string>")

    candidates = []
    for logical, (_physical, col_type) in sorted(mapping.items()):
        raw_val = element_at(col("_fields"), lit(logical))
        casted = raw_val.cast(resolve_spark_type(col_type))
        candidates.append(when(raw_val.isNotNull() & casted.isNull(), lit(logical)))

    return array_filter(array(*candidates), lambda x: x.isNotNull())


def _build_partition_expr(variants_by_logical: dict, available_cols: list):
    """파티션 후보 logical의 모든 타입 변형을 우선순위대로 coalesce.
    날짜 정보가 전혀 없으면 적재 시각으로 대체한다 (파티션 없다고 버리지 않는다)."""
    date_exprs = []
    for logical in PARTITION_SOURCE_CANDIDATES:
        for col_type, physical in variants_by_logical.get(logical, {}).items():
            if physical not in available_cols:
                continue
            if col_type in ("timestamp", "datetime", "date"):
                date_exprs.append(to_date(col(physical)))
            else:
                date_exprs.append(to_date(col(physical).substr(1, 10), "yyyy-MM-dd"))
    date_exprs.append(to_date(current_timestamp()))
    return coalesce(*date_exprs)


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
    batch_df.persist()
    try:
        row_count = batch_df.count()
        if row_count == 0:
            return
        logger.info("[%s Batch %s] 적재 대상 = %d", tier.upper(), batch_id, row_count)

        if args.debug_diagnostics:
            diag = (
                batch_df.groupBy("_meta_status", "_parse_status", "_key_collision")
                .count().collect()
            )
            logger.info(
                "[%s Batch %s] 적재 진단 = %s", tier.upper(), batch_id,
                [(r["_meta_status"], r["_parse_status"], r["_key_collision"], r["count"])
                 for r in diag],
            )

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
        logger.info("[%s Batch %s] Append 완료 -> %s",
                    tier.upper(), batch_id, TIERS[tier]["data_path"])
    finally:
        batch_df.unpersist()


def write_quarantine_batch(
    batch_df: DataFrame,
    batch_id: int,
    tier: str,
    args: argparse.Namespace,
    txn_generation: str,
) -> None:
    if "quarantined_at" not in batch_df.columns:
        batch_df = batch_df.withColumn("quarantined_at", current_timestamp())

    batch_df.persist()
    try:
        row_count = batch_df.count()
        if row_count == 0:
            return
        logger.warning("[%s QUARANTINE Batch %s] 보존 건수 = %d (라우팅 이상)",
                       tier.upper(), batch_id, row_count)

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
    finally:
        batch_df.unpersist()


# =========================================================
# Delta 테이블 사전 초기화
# =========================================================
def init_delta_table(
    spark: SparkSession, path: str, schema: StructType,
    partition_col: str, label: str,
) -> None:
    try:
        DeltaTable.forPath(spark, path)
        logger.info("[Initialize] %s Delta table already exists at %s", label, path)
        return
    except Exception:
        pass

    logger.info("[Initialize] %s not found. Forcing physical creation at %s", label, path)
    empty = spark.createDataFrame([], schema)
    empty.write.format("delta").mode("overwrite").partitionBy(partition_col).save(path)
    logger.info("[Initialize] %s initialized.", label)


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
        StructField("_unmapped_fields", StringType(), True),
        StructField("_cast_failed_fields", ArrayType(StringType()), True),
        StructField("_meta_status", StringType(), True),
        StructField("_parse_status", StringType(), True),
        StructField("_key_collision", BooleanType(), True),
        StructField("_raw_value", StringType(), True),
        StructField(PARTITION_COL, DateType(), True),
        StructField("ingested_at", TimestampType(), True),
    ]


def build_full_schema_from_registry(tier: str, snapshot: dict) -> StructType:
    mesh_fields = []
    for logical, variants in sorted(snapshot.get(tier, {}).items()):
        for col_type, physical in variants.items():
            mesh_fields.append(StructField(physical, resolve_spark_type(col_type), True))
    return StructType(mesh_fields + build_lineage_schema_fields())


def build_quarantine_schema() -> StructType:
    return StructType([
        StructField("tier", StringType(), True),
        StructField("reason", StringType(), True),
        StructField("original", StringType(), True),
        StructField("meta_header", StringType(), True),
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
        description="Weather Kafka -> Ceph Delta Streaming Consumer (동적 스키마 / 무손실 적재)"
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
    p.add_argument("--session-timezone",
                   default=os.environ.get("WEATHER_SESSION_TIMEZONE", "UTC"),
                   help="spark.sql.session.timeZone. run_date 파티션 경계를 결정한다. "
                        "원천 타임스탬프가 'Z'(UTC)로 오므로 기본값 UTC가 원본 충실도 면에서 "
                        "안전하다. 분석가가 KST 기준 일자를 원하면 Asia/Seoul로 지정. "
                        "운영 중 변경 금지")
    p.add_argument("--allow-missing-tier-header", action="store_true",
                   help="tier 헤더가 없는 메시지를 격리하지 않고 구독 토픽 기준으로 처리한다 "
                        "(구 동작). Mesh가 tier를 항상 보내므로 기본값은 격리")
    p.add_argument("--no-preserve-raw", dest="preserve_raw", action="store_false",
                   help="_raw_value 원본 보존을 끈다 (저장 용량 절감, 무결성은 약해짐)")
    p.set_defaults(preserve_raw=True)
    p.add_argument("--debug-diagnostics", action="store_true",
                   help="배치별 meta/파싱 상태 분포를 집계한다 (Spark action 1회 추가)")
    p.add_argument("--log-level", default="INFO",
                   choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    return p.parse_args()


def main() -> None:
    args = parse_args()
    logger.setLevel(getattr(logging, args.log_level))

    tiers = [t.strip() for t in args.tiers.split(",") if t.strip()]
    for t in tiers:
        if t not in TIERS:
            logger.error("알 수 없는 티어: %s. 가능: %s", t, list(TIERS))
            sys.exit(1)

    spark = create_spark_session("weather-kafka-consumer", args.session_timezone)
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
    # getOrCreate가 기존 세션을 반환한 경우 builder의 config가 무시되므로 여기서 확정한다.
    spark.conf.set("spark.sql.session.timeZone", args.session_timezone)

    logger.info("=" * 62)
    logger.info("Weather Kafka Consumer Started (무손실 적재 / 타입 변형 컬럼 분리)")
    logger.info("bootstrap             = %s", args.bootstrap_servers)
    logger.info("tiers (fallback)      = %s", tiers)
    logger.info("schema_registry_path  = %s", args.schema_registry_path)
    logger.info("quarantine_path       = %s (라우팅 이상 전용)", args.quarantine_path)
    logger.info("session_timezone      = %s (run_date 파티션 경계 결정)",
                spark.conf.get("spark.sql.session.timeZone"))
    logger.info("allow_missing_tier    = %s", args.allow_missing_tier_header)
    logger.info("preserve_raw          = %s", args.preserve_raw)
    logger.info("=" * 62)

    init_schema_registry(spark, args.schema_registry_path)
    registry = load_schema_registry(spark, args.schema_registry_path)
    registry_state = SchemaRegistryState(registry)
    logger.info("[Initialize] 로드된 물리 컬럼 수: %s",
                {t: sum(len(v) for v in cols.values()) for t, cols in registry.items()})

    snapshot = registry_state.snapshot()
    for t in tiers:
        try:
            init_delta_table(
                spark, TIERS[t]["data_path"],
                build_full_schema_from_registry(t, snapshot), PARTITION_COL, f"{t} data",
            )
        except Exception as exc:
            logger.warning("%s 테이블 사전 생성 실패(무시하고 진행): %s", t, exc)

    try:
        init_delta_table(
            spark, args.quarantine_path, build_quarantine_schema(), "tier", "quarantine",
        )
    except Exception as exc:
        logger.warning("quarantine 테이블 사전 생성 실패(무시하고 진행): %s", exc)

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
        logger.info("[Started] weather-%s stream (txn_generation=%s)", t, txn_generation)

    logger.info("All %d streaming queries started.", len(queries))
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()