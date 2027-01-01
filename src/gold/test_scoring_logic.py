
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Test-AML-Scoring-Logic")
    .master("local[1]")
    .getOrCreate()
)

# Small, artificial examples with known expected scores.
data = [
    ("no_signal", 5, 0, 10.0, 0),
    ("frequent_only", 20, 0, 10.0, 30),
    ("new_payees_only", 5, 2, 10.0, 40),
    ("rapid_movement_only", 5, 0, 40.0, 30),
    ("all_signals", 20, 2, 40.0, 100),
    ("null_ratio", 5, 0, None, 0),
]

columns = [
    "test_case",
    "prior_24h",
    "new_payees_prior_24h",
    "outgoing_to_incoming_ratio",
    "expected_score"
]

df = spark.createDataFrame(data, columns)

# Apply the same scoring rules as the production pipeline.
result = (
    df
    .withColumn(
        "frequent_payments_flag",
        F.when(F.col("prior_24h") >= 20, 1).otherwise(0)
    )
    .withColumn(
        "new_payee_flag",
        F.when(F.col("new_payees_prior_24h") >= 2, 1).otherwise(0)
    )
    .withColumn(
        "rapid_movement_flag",
        F.when(F.col("outgoing_to_incoming_ratio") >= 40, 1).otherwise(0)
    )
    .withColumn(
        "actual_score",
        F.col("frequent_payments_flag") * 30 +
        F.col("new_payee_flag") * 40 +
        F.col("rapid_movement_flag") * 30
    )
    .withColumn(
        "test_passed",
        F.col("actual_score") == F.col("expected_score")
    )
)

result.select(
    "test_case",
    "expected_score",
    "actual_score",
    "test_passed"
).show(truncate=False)

failed = result.filter(~F.col("test_passed")).count()

if failed == 0:
    print("SUCCESS: All scoring tests passed.")
else:
    raise Exception(f"{failed} scoring tests failed.")

spark.stop()
