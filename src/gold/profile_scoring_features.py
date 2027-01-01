from pyspark.sql import SparkSession
from pyspark.sql import functions as F


spark = (
    SparkSession.builder
    .appName("Profile-AML-Scoring-Features")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

FEATURES_PATH = "data/gold/scoring_features"

# Load only the development period: September 1–15, 2022
features = (
    spark.read.parquet(FEATURES_PATH)
    .filter(
        (F.col("event_date") >= "2022-09-01") &
        (F.col("event_date") <= "2022-09-15")
    )
)

print("\n========== SCORING FEATURE PROFILING ==========")

print("\n1. Development dataset row count:")
print(features.count())

print("\n2. Feature distributions:")

columns = [
    "prior_24h",
    "new_payees_prior_24h",
    "incoming_count_prior_24h",
    "incoming_amount_prior_24h",
    "outgoing_to_incoming_ratio"
]

quantiles = features.approxQuantile(
    columns,
    [0.50, 0.75, 0.90, 0.95, 0.99, 0.995, 0.999, 1.0],
    0.01
)

for column, values in zip(columns, quantiles):
    print(f"\n{column}:")
    for percentile, value in zip(
        ["50%", "75%", "90%", "95%", "99%", "99.5%", "99.9%", "max"],
        values
    ):
        print(f"{percentile}: {value}")

print("\n3. Available ratio values:")
features.select(
    F.count("outgoing_to_incoming_ratio").alias("non_null_ratios"),
    F.sum(
        F.col("outgoing_to_incoming_ratio").isNull().cast("int")
    ).alias("null_ratios")
).show()

# --------------------------------------------------
# 4. High ratio and denominator diagnostics
# --------------------------------------------------

print("\n4. High ratio and denominator diagnostics:")

ratio = F.col("outgoing_to_incoming_ratio")
incoming = F.col("incoming_amount_prior_24h")

features.agg(
    F.count("*").alias("total_transactions"),

    F.count(ratio).alias("non_null_ratios"),

    F.sum(
        (ratio >= 10).cast("long")
    ).alias("ratio_ge_10"),

    F.sum(
        (ratio >= 35).cast("long")
    ).alias("ratio_ge_35"),

    F.sum(
        (ratio >= 40).cast("long")
    ).alias("ratio_ge_40"),

    F.sum(
        ((ratio >= 10) & (incoming < 1)).cast("long")
    ).alias("ratio_ge_10_incoming_lt_1"),

    F.sum(
        ((ratio >= 10) & (incoming < 10)).cast("long")
    ).alias("ratio_ge_10_incoming_lt_10"),

    F.sum(
        ((ratio >= 10) & (incoming < 100)).cast("long")
    ).alias("ratio_ge_10_incoming_lt_100")
).show(truncate=False)


# --------------------------------------------------
# 5. Candidate threshold counts
# --------------------------------------------------

print("\n5. Candidate threshold counts:")

features.agg(
    F.count("*").alias("total_transactions"),

    F.sum(
        (F.col("prior_24h") >= 20).cast("long")
    ).alias("prior_24h_ge_20"),

    F.sum(
        (F.col("new_payees_prior_24h") >= 2).cast("long")
    ).alias("new_payees_ge_2"),

    F.sum(
        (F.col("new_payees_prior_24h") >= 5).cast("long")
    ).alias("new_payees_ge_5"),

    F.sum(
        (F.col("new_payees_prior_24h") >= 10).cast("long")
    ).alias("new_payees_ge_10")
).show(truncate=False)

print("\n========== PROFILING FINISHED ==========")

spark.stop()