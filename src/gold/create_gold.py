from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# --------------------------------------------------
# 1. Spark configuration
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("AML-Gold-Layer")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)


# --------------------------------------------------
# 2. Input and output paths
# --------------------------------------------------

SILVER_PATH = "data/silver/transactions"

GOLD_BANK_SUMMARY_PATH = "data/gold/daily_bank_currency_summary"
GOLD_OUTGOING_PATH = "data/gold/outgoing_transactions"


# --------------------------------------------------
# 3. Read Silver dataset
# --------------------------------------------------

silver_df = spark.read.parquet(SILVER_PATH)

print("Silver dataset loaded successfully.")


# --------------------------------------------------
# 4. Create daily bank and currency summaries
# --------------------------------------------------

daily_bank_summary = (
    silver_df
    .filter(F.col("is_valid") == True)
    .groupBy(
        "event_date",
        "From Bank",
        "Payment Currency"
    )
    .agg(
        F.count("*").alias("transaction_count"),
        F.sum("amount_paid_decimal").alias("total_amount_paid"),
        F.avg("amount_paid_decimal").alias("average_amount_paid"),
        F.min("amount_paid_decimal").alias("minimum_amount_paid"),
        F.max("amount_paid_decimal").alias("maximum_amount_paid")
    )
    .orderBy(
        "event_date",
        "From Bank",
        "Payment Currency"
    )
)

(
    daily_bank_summary
    .write
    .mode("overwrite")
    .partitionBy("event_date")
    .parquet(GOLD_BANK_SUMMARY_PATH)
)

print("Daily bank and currency summaries saved successfully.")


# --------------------------------------------------
# 5. Prepare outgoing transactions
# --------------------------------------------------

outgoing_transactions = (
    silver_df
    .filter(
        (F.col("is_valid") == True) &
        F.col("amount_paid_decimal").isNotNull()
    )
    .select(
        "source_row_number",
        "event_timestamp_utc",
        "event_date",
        "From Bank",
        "Account",
        "To Bank",
        "`Account.1`",
        "Payment Currency",
        "amount_paid_decimal",
        "Is Laundering"
    )
)


# --------------------------------------------------
# 6. Add initial queue fields
# --------------------------------------------------

outgoing_transactions = (
    outgoing_transactions
    .withColumn("suspiciousness_score", F.lit(0))
    .withColumn("selection_reason", F.lit("Pending Day 5 scoring rules"))
    .withColumn("observed_values", F.lit(None).cast("string"))
    .withColumn(
        "supporting_source_row",
        F.col("source_row_number")
    )
)


# --------------------------------------------------
# 7. Rank transactions with stable tie-breaking
# --------------------------------------------------

ranking_window = (
    Window
    .partitionBy("event_date")
    .orderBy(
        F.col("suspiciousness_score").desc(),
        F.col("event_timestamp_utc").asc(),
        F.col("source_row_number").asc()
    )
)

ranked_transactions = (
    outgoing_transactions
    .withColumn(
        "transaction_rank",
        F.row_number().over(ranking_window)
    )
)


# --------------------------------------------------
# 8. Select top 50 transactions per day
# --------------------------------------------------

daily_review_queue = (
    ranked_transactions
    .filter(F.col("transaction_rank") <= 50)
    .orderBy("event_date", "transaction_rank")
)


# --------------------------------------------------
# 9. Save outgoing transactions and review queue
# --------------------------------------------------

(
    outgoing_transactions
    .write
    .mode("overwrite")
    .partitionBy("event_date")
    .parquet(GOLD_OUTGOING_PATH)
)

(
    daily_review_queue
    .write
    .mode("overwrite")
    .partitionBy("event_date")
    .parquet("data/gold/daily_review_queue")
)

print("Outgoing transactions saved successfully.")
print("Daily top-50 review queue saved successfully.")

spark.stop()