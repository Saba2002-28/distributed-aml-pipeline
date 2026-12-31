from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, when, concat_ws, expr, length, lit
from pyspark.sql.types import StructType, StructField, StringType

spark = (
    SparkSession.builder
    .appName("AML-Silver-Validation-Test")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Small controlled test dataset
schema = StructType([
    StructField("Transaction_ID", StringType(), False),
    StructField("Amount Paid", StringType(), True),
    StructField("Payment Currency", StringType(), True),
])

data = [
    ("TEST-001", "150.50", "USD"),
    ("TEST-002", "not-a-number", "USD"),
    ("TEST-003", "200.00", ""),
]

df = spark.createDataFrame(data, schema)

# Apply the relevant Silver validation rules
test_df = df.withColumn(
    "amount_paid_decimal",
    expr("try_cast(trim(`Amount Paid`) AS DECIMAL(38,18))")
)

test_df = test_df.withColumn(
    "validation_errors",
    concat_ws(
        " | ",
        when(
            col("amount_paid_decimal").isNull(),
            lit("invalid_amount_paid")
        ),
        when(
            col("Payment Currency").isNull()
            | (trim(col("Payment Currency")) == ""),
            lit("missing_payment_currency")
        )
    )
)

test_df = test_df.withColumn(
    "is_valid",
    length(col("validation_errors")) == 0
)

print("\n===== CONTROLLED VALIDATION TEST =====")
test_df.select(
    "Transaction_ID",
    "Amount Paid",
    "Payment Currency",
    "validation_errors",
    "is_valid"
).show(truncate=False)

accepted = test_df.filter(col("is_valid")).count()
rejected = test_df.filter(~col("is_valid")).count()

print("Total test rows:", test_df.count())
print("Accepted test rows:", accepted)
print("Rejected test rows:", rejected)
print("Counts reconcile:", accepted + rejected == 3)

# Save rejected test rows separately
test_quarantine_path = "data/silver_test/quarantine"

test_df.filter(~col("is_valid")) \
    .write \
    .mode("overwrite") \
    .parquet(test_quarantine_path)

print("Test quarantine path:", test_quarantine_path)
print("Test completed successfully:", accepted == 1 and rejected == 2)

assert accepted == 1
assert rejected == 2

spark.stop()