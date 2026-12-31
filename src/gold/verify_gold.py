from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, max as spark_max, min as spark_min

spark = (
    SparkSession.builder
    .appName("VerifyGoldLayer")
    .getOrCreate()
)

queue_path = "/workspace/data/gold/daily_review_queue"

df = spark.read.parquet(queue_path)

print("\n===== GOLD REVIEW QUEUE SCHEMA =====")
df.printSchema()

print("\n===== TOTAL REVIEW QUEUE ROWS =====")
print(df.count())

print("\n===== ROW COUNT PER DAY =====")
daily_counts = (
    df.groupBy("event_date")
    .agg(count("*").alias("transaction_count"))
    .orderBy("event_date")
)

daily_counts.show(30, False)

print("\n===== TOP-50 VALIDATION =====")
max_daily_count = daily_counts.agg(
    spark_max("transaction_count")
).first()[0]

print(f"Maximum transactions in one day: {max_daily_count}")

if max_daily_count <= 50:
    print("SUCCESS: No day contains more than 50 transactions.")
else:
    print("FAILURE: At least one day contains more than 50 transactions.")

print("\n===== RANK VALIDATION =====")
rank_stats = df.agg(
    spark_min("transaction_rank").alias("minimum_rank"),
    spark_max("transaction_rank").alias("maximum_rank")
)

rank_stats.show()

print("\n===== DUPLICATE TRANSACTION CHECK =====")
duplicate_count = (
    df.groupBy("source_row_number")
    .count()
    .filter(col("count") > 1)
    .count()
)

print(f"Duplicate source_row_number values: {duplicate_count}")

if duplicate_count == 0:
    print("SUCCESS: No duplicate transactions in the review queue.")
else:
    print("FAILURE: Duplicate transactions detected.")

spark.stop()