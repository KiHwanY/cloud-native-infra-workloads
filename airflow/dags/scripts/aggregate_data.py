from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

# 1. SparkSession 설정
spark = SparkSession.builder \
    .appName("Delta-FileName-Statistics") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 2. 경로 설정 (수정됨: CSV와 JSON 경로 두 곳에서 읽어야 함)
path_csv = "s3a://eluna-dev-csv/kafka_log"
path_json = "s3a://eluna-dev-json/kafka_log"

# 출력 경로도 통계 내용에 맞게 이름 변경 (예: filename_counts)
output_path = "s3a://delta/trino_db/filename_counts" 

print("데이터 읽기 및 병합 시작...")

# 두 경로에서 각각 읽어온 뒤 하나의 데이터프레임으로 합치기 (union)
df_csv = spark.read.format("delta").load(path_csv)
df_json = spark.read.format("delta").load(path_json)
df = df_csv.unionByName(df_json, allowMissingColumns=True)

# 3. 파일명(file_nm) 기준 집계 (정규식 다 빼고 아주 심플하게 변경)
print("파일명 기준 집계 수행 중...")

file_agg_df = df.groupBy("file_nm") \
    .agg(count("*").alias("log_count")) \
    .orderBy(col("log_count").desc())

# 4. 결과 미리보기
print("파일명별 집계 상위 결과:")
file_agg_df.show(20)

# 5. 결과 저장
print(f"통계 저장 중: {output_path}")
file_agg_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save(output_path)

print("작업 완료!")
spark.stop()