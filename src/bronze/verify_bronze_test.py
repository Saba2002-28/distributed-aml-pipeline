from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = (
    SparkSession.builder
    .appName("Verify Genuine Duplicate Transactions")
    .getOrCreate()
)

path = (
    "data/bronze_test/bronze/deliveries/"
    "4fb15455ed46ed41cd4fe38ee6835a19eec9eebe772cf5faa5875be8eb9906ad"
)

df = spark.read.parquet(path)

print("\n--- BRONZE DUPLICATE TRANSACTION TEST ---")

print("Total stored rows:", df.count())

original_columns = [
    "Timestamp",
    "From Bank",
    "Account",
    "To Bank",
    "Account.1",
    "Amount Received",
    "Receiving Currency",
    "Amount Paid",
    "Payment Currency",
    "Payment Format",
    "Is Laundering"
]

distinct_count = df.select(
    *[col(f"`{name}`") for name in original_columns]
).distinct().count()

print("Distinct original transactions:", distinct_count)

print("Source row identities:")
df.select("source_row_number").orderBy("source_row_number").show()

spark.stop()