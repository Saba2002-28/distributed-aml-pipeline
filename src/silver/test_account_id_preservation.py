from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import concat_ws, col

spark = (
    SparkSession.builder
    .appName("Account ID Preservation Test")
    .getOrCreate()
)

schema = StructType([
    StructField("From Bank", StringType(), True),
    StructField("Account", StringType(), True),
])

test_data = [
    ("00123", "000456789"),
    ("00007", "000012345"),
]

df = spark.createDataFrame(test_data, schema)

result = df.withColumn(
    "sender_account_id",
    concat_ws(":", col("`From Bank`"), col("Account"))
)

result.show(truncate=False)

expected = [
    "00123:000456789",
    "00007:000012345",
]

actual = [
    row["sender_account_id"]
    for row in result.collect()
]

assert actual == expected, "Leading zeros were not preserved!"

print("SUCCESS: Leading zeros are preserved in account identifiers.")

spark.stop()