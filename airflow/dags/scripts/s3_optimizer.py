import json
import time
import boto3
import requests
from datetime import datetime, timedelta, timezone
from botocore.exceptions import ClientError

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

KST = timezone(timedelta(hours=9))

SKIP_PREFIXES = (
    'dt=',
    'optimizer_logs/',
    'job_events/',
    'stage_events/',
    'app_events/',
)

EVENT_ROUTING = {
    'SparkListenerJobStart':         'job_events',
    'SparkListenerJobEnd':           'job_events',
    'SparkListenerStageSubmitted':   'stage_events',
    'SparkListenerStageCompleted':   'stage_events',
    'SparkListenerApplicationStart': 'app_events',
    'SparkListenerApplicationEnd':   'app_events',
}

S3_BUCKET = 'spark-event-logs'
S3_ENDPOINT = 'http://rook-ceph-rgw-ceph-store.rook-ceph.svc:80'
S3_ACCESS_KEY = 'QI6AB6941SDVTBTTAIWP'
S3_SECRET_KEY = 'Ip0vzBa9W1U1ROoWInYkA61TacQzoUuchzst54Jn'

TRINO_URL = 'http://192.168.2.9:30140/v1/statement'
TRINO_HEADERS = {'X-Trino-User': 'admin'}
TRINO_SCHEMA = 'spark_logs'

EVENTLOG_MARKER = 'optimizer_logs/.keep'

# --- 배치 제한: 개수 AND 크기, 먼저 도달하는 쪽에서 끊음 ---
MAX_FILES_PER_RUN = 500                       # 한 run 최대 파일 수
MAX_BYTES_PER_RUN = 512 * 1024 * 1024         # 한 run 최대 누적 바이트 (512MB)

# 파일 하나가 이 크기를 넘으면 executor OOM 위험이 있으므로 경고만 남기고 포함
SINGLE_FILE_WARN_BYTES = 128 * 1024 * 1024    # 128MB


# ---------------------------------------------------------------------------
# S3 유틸 (드라이버에서만 실행: 목록/삭제/디렉터리 보장)
# ---------------------------------------------------------------------------
def make_s3_client():
    return boto3.client(
        's3',
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
    )


def ensure_eventlog_dir(s3):
    """eventLog 디렉터리(optimizer_logs/) 최초 1회 생성, 이미 있으면 스킵"""
    try:
        s3.head_object(Bucket=S3_BUCKET, Key=EVENTLOG_MARKER)
        print(f"eventLog 디렉터리 이미 존재 (스킵): {EVENTLOG_MARKER}")
    except ClientError as e:
        error_code = e.response.get('Error', {}).get('Code', '')
        if error_code in ('404', 'NoSuchKey', 'NotFound'):
            s3.put_object(Bucket=S3_BUCKET, Key=EVENTLOG_MARKER, Body=b'')
            print(f"eventLog 디렉터리 생성 완료: {EVENTLOG_MARKER}")
        else:
            print(f"eventLog 디렉터리 확인 오류 (code={error_code}): {str(e)}")
            raise


def list_target_files(s3):
    """
    처리 대상 파일 목록을 드라이버에서 결정한다.
    - SKIP_PREFIXES / 디렉터리 마커 / .inprogress 제외
    - LastModified 오래된 순 정렬 (특정 파일 영구 방치 방지)
    - 개수 AND 누적 크기 상한, 먼저 도달하는 쪽에서 배치 컷
    파일 '내용'은 절대 읽지 않는다. 메타데이터(Key, Size)만 다룬다.
    """
    candidates = []
    paginator = s3.get_paginator('list_objects_v2')
    for page in paginator.paginate(Bucket=S3_BUCKET):
        for obj in page.get('Contents', []):
            key = obj['Key']
            if any(key.startswith(prefix) for prefix in SKIP_PREFIXES):
                continue
            if key.endswith('/'):
                continue
            if key.endswith('.inprogress'):
                # 아직 쓰는 중인 event log — 다음 run에서 처리
                continue
            candidates.append((key, obj['Size'], obj['LastModified']))

    # 오래된 것부터
    candidates.sort(key=lambda x: x[2])

    selected = []
    total_bytes = 0
    for key, size, _ in candidates:
        if len(selected) >= MAX_FILES_PER_RUN:
            print(f"배치 제한: 파일 개수 {MAX_FILES_PER_RUN} 도달, 나머지는 다음 실행에서 처리")
            break
        if total_bytes + size > MAX_BYTES_PER_RUN and selected:
            print(f"배치 제한: 누적 크기 {MAX_BYTES_PER_RUN} 초과 예정, 나머지는 다음 실행에서 처리")
            break
        if size > SINGLE_FILE_WARN_BYTES:
            print(f"[WARN] 대형 파일 감지 ({size} bytes): {key}")
        selected.append(key)
        total_bytes += size

    print(f"대상 파일 {len(selected)}개 선택 (누적 {total_bytes} bytes / 후보 {len(candidates)}개)")
    return selected


def delete_processed(s3, processed_keys):
    """처리 완료된 원본 파일 삭제 (write 성공 후에만 호출)"""
    failed_keys = []
    # batch delete (최대 1000개씩)
    for i in range(0, len(processed_keys), 1000):
        chunk = processed_keys[i:i + 1000]
        try:
            resp = s3.delete_objects(
                Bucket=S3_BUCKET,
                Delete={'Objects': [{'Key': k} for k in chunk], 'Quiet': True},
            )
            for err in resp.get('Errors', []):
                print(f"삭제 실패 ({err.get('Key')}): {err.get('Message')}")
                failed_keys.append(err.get('Key'))
        except Exception as e:
            print(f"삭제 배치 실패: {str(e)}")
            failed_keys.extend(chunk)

    if failed_keys:
        raise Exception(
            f"원본 삭제 실패 {len(failed_keys)}개 → 중복 적재 방지를 위해 실패 처리: {failed_keys}"
        )
    print(f"원본 삭제 완료: {len(processed_keys)}개")


# ---------------------------------------------------------------------------
# Trino 테이블 등록 (드라이버, 최초 1회)
# ---------------------------------------------------------------------------
def run_trino_query(query):
    response = requests.post(TRINO_URL, headers=TRINO_HEADERS, data=query)
    result = response.json()
    next_uri = result.get('nextUri')
    while next_uri:
        time.sleep(1)
        response = requests.get(next_uri, headers=TRINO_HEADERS)
        result = response.json()
        next_uri = result.get('nextUri')
    return result


def register_tables():
    for table_name in sorted(set(EVENT_ROUTING.values())):
        query = f"""
            CALL delta.system.register_table(
                schema_name => '{TRINO_SCHEMA}',
                table_name => '{table_name}',
                table_location => 's3a://{S3_BUCKET}/{table_name}'
            )
        """
        try:
            result = run_trino_query(query)
            error = result.get('error', {})
            if error:
                error_msg = error.get('message', '')
                if 'already exists' in error_msg.lower():
                    print(f"테이블 이미 등록됨 (스킵): {table_name}")
                else:
                    print(f"테이블 등록 오류 ({table_name}): {error_msg}")
            else:
                print(f"테이블 등록 완료: {table_name}")
        except Exception as e:
            print(f"테이블 등록 요청 실패 ({table_name}): {str(e)}")


# ---------------------------------------------------------------------------
# 이벤트 → regdt 추출 (executor에서 실행되는 순수 함수)
# ---------------------------------------------------------------------------
def extract_regdt_from_event(event, now_str):
    """event dict에서 regdt 문자열(KST) 추출. executor에서 mapPartitions로 호출."""
    et = event.get('Event', '')
    ms = None
    if et == 'SparkListenerJobStart':
        ms = event.get('Submission Time')
    elif et == 'SparkListenerJobEnd':
        ms = event.get('Completion Time')
    elif et == 'SparkListenerStageSubmitted':
        ms = event.get('Stage Info', {}).get('Submission Time')
    elif et == 'SparkListenerStageCompleted':
        ms = event.get('Stage Info', {}).get('Completion Time')
    elif et in ('SparkListenerApplicationStart', 'SparkListenerApplicationEnd'):
        ms = event.get('Timestamp')

    if ms is None:
        # regdt 없는 이벤트는 처리 시각으로 대체
        return now_str
    dt = datetime.fromtimestamp(ms / 1000, tz=KST)
    return dt.strftime('%Y-%m-%d %H:%M:%S')


def parse_partition(rows_iter, routing_bc, now_str):
    """
    executor에서 파티션 단위로 실행.
    입력: (value=원본 라인, source_path) Row 이터레이터
    출력: (line, dt, source_file, target) 튜플
    - JSON 파싱, 이벤트 타입 라우팅, regdt/dt 계산 모두 여기서 수행 (드라이버 부하 0)
    """
    routing = routing_bc.value
    for row in rows_iter:
        line = row['value']
        source_path = row['source_path']
        if not line or not line.strip():
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue

        event_type = event.get('Event', '')
        target = routing.get(event_type)
        if not target:
            continue

        regdt = extract_regdt_from_event(event, now_str)
        event['regdt'] = regdt
        dt = regdt[:10] if regdt else now_str[:10]

        # source_file: 원본 파일명만 (JOIN 키)
        source_file = source_path.split('/')[-1]
        out_line = json.dumps(event, ensure_ascii=False)
        yield (out_line, dt, source_file, target)


# ---------------------------------------------------------------------------
# 메인 처리: executor 병렬 읽기·파싱·적재
# ---------------------------------------------------------------------------
def process_batch(spark, keys):
    """
    keys: 처리할 S3 오브젝트 키 목록 (드라이버가 정렬·배치한 결과)
    반환: table_name -> 저장 건수 dict
    """
    if not keys:
        return {}

    # executor가 직접 읽도록 s3a:// 전체 경로 리스트 구성
    paths = [f"s3a://{S3_BUCKET}/{k}" for k in keys]

    # spark.read.text: executor가 병렬로 파일을 읽음. 드라이버는 경로 리스트만 넘김.
    # input_file_name()으로 각 라인의 출처 파일을 추적 → source_file 및 삭제 대상 확인.
    raw = (
        spark.read.text(paths)
        .withColumn('source_path', F.input_file_name())
    )

    now_str = datetime.now(KST).strftime('%Y-%m-%d %H:%M:%S')
    routing_bc = spark.sparkContext.broadcast(EVENT_ROUTING)

    out_schema = StructType([
        StructField('line', StringType(), False),
        StructField('dt', StringType(), False),
        StructField('source_file', StringType(), False),
        StructField('target', StringType(), False),
    ])

    parsed = (
        raw.rdd
        .mapPartitions(lambda it: parse_partition(it, routing_bc, now_str))
        .toDF(out_schema)
    )

    # 한 번의 액션으로 끝내기 위해 대상별로 필터 후 write.
    # parsed를 캐시해서 target별 재계산 방지 (executor 메모리 내, 드라이버 아님)
    parsed = parsed.persist()

    counts = {}
    try:
        for table_name in sorted(set(EVENT_ROUTING.values())):
            sub = parsed.filter(F.col('target') == table_name) \
                        .select('line', 'dt', 'source_file')
            cnt = sub.count()
            if cnt == 0:
                print(f"{table_name}: 저장할 데이터 없음 (스킵)")
                counts[table_name] = 0
                continue

            output_path = f"s3a://{S3_BUCKET}/{table_name}"
            sub.write \
               .mode('append') \
               .format('delta') \
               .partitionBy('dt') \
               .save(output_path)
            print(f"Delta 저장 완료: {table_name} ({cnt}건)")
            counts[table_name] = cnt
    finally:
        parsed.unpersist()

    return counts


def main():
    s3 = make_s3_client()

    print("[STEP 0] eventLog 디렉터리 확인/생성...")
    ensure_eventlog_dir(s3)

    spark = SparkSession.builder \
        .appName("Spark-S3-Optimizer") \
        .config("spark.sql.session.timeZone", "Asia/Seoul") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try:
        start_time = datetime.now(KST)
        print(f"[START] 옵티마이저 시작: {start_time.strftime('%Y-%m-%d %H:%M:%S')}")

        # STEP 1: 드라이버는 '목록'만 결정 (정렬 + 개수/크기 배치 컷)
        print("[STEP 1] 대상 파일 목록 결정...")
        keys = list_target_files(s3)

        if not keys:
            print("[SKIP] 처리할 파일 없음, 종료")
            return

        # STEP 2: executor 병렬 읽기·파싱·적재
        print("[STEP 2] executor 병렬 처리 및 Delta 저장 시작...")
        counts = process_batch(spark, keys)
        total = sum(counts.values())
        print(f"[STEP 2 완료] 총 {total}건 적재")
        for t, c in counts.items():
            print(f"  └── {t}: {c}건")

        # STEP 3: 테이블 등록 확인 (최초 1회, 이후 스킵됨)
        print("[STEP 3] Delta 테이블 등록 확인...")
        register_tables()

        # STEP 4: write 성공 후에만 이 배치의 파일 삭제
        #   - keys는 드라이버가 명시적으로 들고 있는 '이번 배치'만 → 멱등성 보장
        #   - write가 예외 없이 끝난 경우에만 여기 도달
        print("[STEP 4] 원본 파일 삭제 시작...")
        delete_processed(s3, keys)
        print("[STEP 4 완료] 원본 파일 삭제 완료")

        end_time = datetime.now(KST)
        elapsed = (end_time - start_time).seconds
        print(f"[END] 옵티마이저 완료: {end_time.strftime('%Y-%m-%d %H:%M:%S')} / 소요시간: {elapsed}초")

    except Exception as e:
        print(f"[ERROR] 옵티마이저 실패: {str(e)}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()