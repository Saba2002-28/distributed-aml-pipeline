from pyspark.sql import SparkSession
from pyspark.sql import functions as F


spark = (
    SparkSession.builder
    .appName("Verify-AML-Scoring-Features")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)



FEATURES_PATH = "data/gold/scoring_features"

features = spark.read.parquet(FEATURES_PATH)

print("\n========== SCORING FEATURES VERIFICATION ==========")

print("\n1. Total rows:")
print(features.count())

print("\n2. Date coverage:")
features.select("event_date").distinct().orderBy("event_date").show(30, False)

print("\n3. Prior 24-hour transaction count statistics:")
features.select("prior_24h").summary(
    "count", "min", "25%", "50%", "75%", "90%", "95%", "99%", "max"
).show()

print("\n4. New payees prior 24-hour statistics:")
features.select("new_payees_prior_24h").summary(
    "count", "min", "25%", "50%", "75%", "90%", "95%", "99%", "max"
).show()

print("\n5. Incoming transaction count statistics:")
features.select("incoming_count_prior_24h").summary(
    "count", "min", "25%", "50%", "75%", "90%", "95%", "99%", "max"
).show()

print("\n6. Incoming amount statistics:")
features.select("incoming_amount_prior_24h").summary(
    "count", "min", "25%", "50%", "75%", "90%", "95%", "99%", "max"
).show()

print("\n7. Outgoing-to-incoming ratio statistics:")
features.select("outgoing_to_incoming_ratio").summary(
    "count", "min", "25%", "50%", "75%", "90%", "95%", "99%", "max"
).show()

print("\n5. Sample transactions:")
features.select(
    "source_row_number",
    "event_timestamp_utc",
    "sender_account_id",
    "receiver_account_id",
    "amount_paid_decimal",
    "prior_24h",
    "new_payees_prior_24h"
).orderBy("event_timestamp_utc").show(10, False)

print("\n8. Null and negative-value checks:")
features.select(
    F.sum(F.col("prior_24h").isNull().cast("int")).alias("null_prior_24h"),
    F.sum(F.col("new_payees_prior_24h").isNull().cast("int")).alias("null_new_payees"),
    F.sum(F.col("incoming_count_prior_24h").isNull().cast("int")).alias("null_incoming_count"),
    F.sum(F.col("incoming_amount_prior_24h").isNull().cast("int")).alias("null_incoming_amount"),
    F.sum(F.col("outgoing_to_incoming_ratio").isNull().cast("int")).alias("null_ratio"),
    F.sum(F.col("source_row_number").isNull().cast("int")).alias("null_source_row"),
    F.sum((F.col("prior_24h") < 0).cast("int")).alias("negative_prior_24h"),
    F.sum((F.col("new_payees_prior_24h") < 0).cast("int")).alias("negative_new_payees"),
    F.sum((F.col("incoming_count_prior_24h") < 0).cast("int")).alias("negative_incoming_count"),
    F.sum((F.col("incoming_amount_prior_24h") < 0).cast("int")).alias("negative_incoming_amount"),
    F.sum((F.col("outgoing_to_incoming_ratio") < 0).cast("int")).alias("negative_ratio")
).show()

print("========== VERIFICATION FINISHED ==========")

spark.stop()