import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, split, posexplode, broadcast, current_timestamp

def parse_args():
    parser = argparse.ArgumentParser(description="데이터셋 파일 컬럼별 통계 집계 배치")
    parser.add_argument("--file-id", required=True, help="집계할 파일 ID")
    parser.add_argument("--data-path", default="s3a://mesh-bucket/data/", help="원본 데이터 테이블 경로")
    parser.add_argument("--output-path", default="s3a://mesh-bucket/stats/", help="집계 결과 저장 경로")
    return parser.parse_args()

def main():
    args = parse_args()
    target_file_id = args.file_id

    # 1. Spark Session 초기화
    spark = (
        SparkSession.builder
        .appName(f"Dataset-Column-Aggregator-{target_file_id}")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print(f"========== 집계 작업 시작 ==========")
    print(f"Target File ID : {target_file_id}")
    
    # 2. 원본 데이터 로드 (미리 쌓인 Delta 테이블 기준)
    df = spark.read.format("delta").load(args.data_path)

    # 3. 헤더(컬럼명) 추출 (row_no = '0')
    # 파일 크기에 상관없이 헤더는 1줄이므로 드라이버(Python)로 바로 당겨옵니다.
    header_row = df.filter((col("file_id") == target_file_id) & (col("row_no") == '0')).select("content").first()
    
    if not header_row:
        print(f"[오류] 해당 file_id({target_file_id})의 헤더(row_no=0)를 찾을 수 없습니다. 작업을 종료합니다.")
        return

    # "Id,ActivityHour,Calories" -> ['Id', 'ActivityHour', 'Calories']
    column_names = header_row["content"].split(",")
    print(f"추출된 컬럼 목록: {column_names}")

    # 4. 컬럼명 매핑용 DataFrame 생성 (컬럼 인덱스 -> 컬럼명)
    # 예: [(0, 'Id'), (1, 'ActivityHour'), (2, 'Calories')]
    mapping_data = [(i, name) for i, name in enumerate(column_names)]
    mapping_df = spark.createDataFrame(mapping_data, ["col_index", "column_name"])

    # 5. 실제 데이터 필터링 (row_no != '0')
    data_df = df.filter((col("file_id") == target_file_id) & (col("row_no") != '0'))

    # 6. 분산 병렬 파싱 및 변환 (가장 중요한 핵심 로직)
    # 6-1. content를 콤마(,) 기준으로 배열(Array)로 쪼갭니다.
    split_df = data_df.withColumn("val_array", split(col("content"), ","))

    # 6-2. posexplode를 사용해 배열을 풀어버립니다. (인덱스와 값이 한 줄씩 생성됨)
    # 변환 전: [1503960366, 3/12/2016, 48]
    # 변환 후: (0, 1503960366), (1, 3/12/2016), (2, 48)
    exploded_df = split_df.select(
        col("file_id"), 
        posexplode(col("val_array")).alias("col_index", "column_value")
    )

    # 6-3. 인덱스를 기준으로 실제 컬럼명을 조인해 줍니다. (매핑 테이블은 작으므로 broadcast 조인)
    joined_df = exploded_df.join(broadcast(mapping_df), on="col_index", how="inner")

    # 7. 컬럼별 값 그룹화 및 카운트 집계
    agg_df = (
        joined_df.groupBy("file_id", "column_name", "column_value")
        .count()
        .withColumnRenamed("count", "value_count")
    )

    # 8. 최종 스키마 완성 (processed_at 추가)
    final_df = agg_df.withColumn("processed_at", current_timestamp()).select(
        "file_id",
        "column_name",
        "column_value",
        "value_count",
        "processed_at"
    )

    # 9. 결과 저장 (Append 모드)
    # (결과를 Trino 등에서 읽을 수 있도록 Delta Lake로 저장)
    (
        final_df.write
        .format("delta")
        .mode("append")
        .save(args.output_path)
    )

    print(f"========== 집계 완료 및 저장 성공 ==========")

if __name__ == "__main__":
    main()