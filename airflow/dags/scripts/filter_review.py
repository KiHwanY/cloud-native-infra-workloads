import sys
import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, to_timestamp

def main():
    # 1. Airflow 배치로부터 정확한 집계 대상 구간(시작/종료)을 아규먼트로 전달받음
    parser = argparse.ArgumentParser()
    parser.add_argument("--start_date", type=str, required=True, help="집계 시작 시간 (YYYY-MM-DD HH:MM:SS)")
    parser.add_argument("--end_date", type=str, required=True, help="집계 종료 시간 (YYYY-MM-DD HH:MM:SS)")
    parser.add_argument("--interval_minutes", type=int, required=True, help="집계 주기 (분 단위)")
    args = parser.parse_known_args()[0]
    interval_min = args.interval_minutes
    start_time = args.start_date
    end_time = args.end_date
    
    # dt 컬럼 값은 시작 시간 기준의 날짜(YYYY-MM-DD)를 자동 추출
    dt_today = start_time.split(" ")[0]

    # 2. SparkSession 초기화 (Delta Lake 환경 연동)
    spark = SparkSession.builder \
        .appName("Yelp-TimeWindow-Stats-Aggregator") \
        .config("spark.sql.session.timeZone", "Asia/Seoul") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # S3 물리 경로 매핑 (Delta format 적용 대상)
    path_curated = "s3a://eluna-yelp-curated/clean"
    path_rejected = "s3a://eluna-yelp-rejected/quarantine"
    output_stats = "s3a://eluna-dev-review-json/review_stats/"

    print(f"[{start_time} ~ {end_time}] {interval_min}분 고정 구간 Delta 데이터 집계 분석 시작...")

    # 3. 데이터가 밀리거나 지연되어도 중복/누락이 없도록 [start_date <= reg_dt < end_date] 구간 정밀 타격
    try:
        # 💡 reg_dt 컬럼을 string으로 명시적 변환하여 Airflow가 준 KST 문자열과 포맷을 완벽하게 일치시킵니다.
        curated_df = spark.read.format("delta").load(path_curated) \
            .withColumn("reg_dt_str", col("reg_dt").cast("string")) \
            .filter((col("reg_dt_str") >= lit(start_time)) & (col("reg_dt_str") < lit(end_time)))
        curated_cnt = curated_df.count()
    except Exception as e:
        print(f"Curated 데이터 로드 실패 혹은 범위 내 데이터 없음: {e}")
        curated_cnt = 0

    try:
        rejected_df = spark.read.format("delta").load(path_rejected) \
            .withColumn("reg_dt_str", col("reg_dt").cast("string")) \
            .filter((col("reg_dt_str") >= lit(start_time)) & (col("reg_dt_str") < lit(end_time)))
        rejected_cnt = rejected_df.count()
    except Exception as e:
        print(f"Rejected 데이터 로드 실패 혹은 범위 내 데이터 없음: {e}")
        rejected_cnt = 0

    total_cnt = curated_cnt + rejected_cnt

    # 4. 성공률 계산
    success_rate = 0.0
    if total_cnt > 0:
        success_rate = round((curated_cnt / total_cnt) * 100.0, 2)

    print(f"구간 분석 완료 -> 총합: {total_cnt} / 성공: {curated_cnt} / 실패: {rejected_cnt} / 성공률: {success_rate}%")

    # 5. 테이블의 'updated_at' 자리에 end_date(예: 13:50:00)를 박아서 타임라인 데이터로 식별화
    stats_data = [(dt_today, total_cnt, curated_cnt, rejected_cnt, success_rate, end_time)]
    stats_schema = ["dt", "total_count", "success_count", "failed_count", "success_rate", "updated_at"]

    stats_df = spark.createDataFrame(stats_data, stats_schema)

    # 6. S3에 Delta 포맷으로 완벽하게 누적(Append) 저장
    if total_cnt > 0:
        stats_df.write \
            .mode("append") \
            .format("delta") \
            .save(output_stats)
        print(f"[{end_time}] 타임라인 통계 데이터가 Delta Lake에 정상 추가(Append)되었습니다.")
    else:
        print(f"{start_time} ~ {end_time} 구간 내에 유입된 로그 데이터가 0건이므로 적재를 생략합니다.")

    spark.stop()

if __name__ == "__main__":
    main()