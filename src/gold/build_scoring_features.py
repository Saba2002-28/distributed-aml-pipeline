from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# --------------------------------------------------
# 1. Spark configuration
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("AML-Scoring-Features")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)


# --------------------------------------------------
# 2. Input and output paths
# --------------------------------------------------

SILVER_PATH = "data/silver/transactions"
FEATURES_PATH = "data/gold/scoring_features"


# --------------------------------------------------
# 3. Read valid outgoing transactions
# --------------------------------------------------

transactions = (
    spark.read.parquet(SILVER_PATH)
    .filter(F.col("is_valid") == True)
    .filter(F.col("amount_paid_decimal") > 0)
    .select(
        "source_row_number",
        "event_timestamp_utc",
        "event_date",
        "From Bank",
        "sender_account_id",
        "To Bank",
        "receiver_account_id",
        "Payment Currency",
        "Receiving Currency",
        "amount_paid_decimal",
        "amount_received_decimal"
    )
)

print("Valid outgoing transactions loaded.")


# --------------------------------------------------
# 4. Calculate previous 24-hour transaction count
# --------------------------------------------------

window_24h = (
    Window
    .partitionBy(
        "From Bank",
        "sender_account_id",
        "Payment Currency"
    )
    .orderBy(F.col("event_timestamp_utc").cast("long"))
    .rangeBetween(-86400, -1)
)

scoring_features = transactions.withColumn(
    "prior_24h",
    F.count("*").over(window_24h)
)



# --------------------------------------------------
# 6. Count new payees in the previous 24 hours
# --------------------------------------------------

# Keep all transactions, including self-transfers, as scoring rows.
# Only non-self-transfers can create new-payee events.
payee_transactions = transactions.filter(
    ~(
        (F.col("From Bank") == F.col("To Bank")) &
        (F.col("sender_account_id") == F.col("receiver_account_id"))
    )
)

# Create a row for every transaction timestamp.
transaction_rows = (
    transactions
    .select(
        "source_row_number",
        "From Bank",
        "sender_account_id",
        "Payment Currency",
        F.col("event_timestamp_utc").cast("long").alias("event_seconds")
    )
    .withColumn("is_new_payee_event", F.lit(0))
)

# Rebuild first-seen payee events using non-self-transfers only.
payee_window = (
    Window
    .partitionBy(
        "From Bank",
        "sender_account_id",
        "Payment Currency",
        "To Bank",
        "receiver_account_id"
    )
    .orderBy(F.col("event_timestamp_utc").cast("long"))
)

payee_events = (
    payee_transactions
    .withColumn("payee_rank", F.row_number().over(payee_window))
    .filter(F.col("payee_rank") == 1)
    .select(
        "From Bank",
        "sender_account_id",
        "Payment Currency",
        F.col("event_timestamp_utc").cast("long").alias("event_seconds")
    )
    .withColumn("source_row_number", F.lit(None).cast("long"))
    .withColumn("is_new_payee_event", F.lit(1))
)

# Combine transaction rows and first-seen payee events.
combined_events = transaction_rows.unionByName(payee_events)

payee_count_window = (
    Window
    .partitionBy(
        "From Bank",
        "sender_account_id",
        "Payment Currency"
    )
    .orderBy("event_seconds")
    .rangeBetween(-86400, -1)
)

combined_events = combined_events.withColumn(
    "new_payees_prior_24h",
    F.sum("is_new_payee_event").over(payee_count_window)
)

# Keep transaction rows and attach their new-payee counts.
new_payee_features = (
    combined_events
    .filter(F.col("source_row_number").isNotNull())
    .select("source_row_number", "new_payees_prior_24h")
)

scoring_features = scoring_features.join(
    new_payee_features,
    on="source_row_number",
    how="left"
).fillna({"new_payees_prior_24h": 0})

print("New-payee features calculated.")

# --------------------------------------------------
# 7. Calculate incoming-funds movement features
# --------------------------------------------------

# Exclude self-transfers from incoming-fund events.
# Keep all outgoing transactions as scoring rows.
non_self_transfers = transactions.filter(
    ~(
        (F.col("From Bank") == F.col("To Bank")) &
        (F.col("sender_account_id") == F.col("receiver_account_id"))
    )
)

# Create scoring rows using the sender's bank and account.
outgoing_rows = (
    transactions
    .select(
        "source_row_number",
        F.col("From Bank").alias("bank"),
        F.col("sender_account_id").alias("account_id"),
        "Payment Currency",
        F.col("event_timestamp_utc").cast("long").alias("event_seconds")
    )
    .withColumn("is_incoming_event", F.lit(0))
    .withColumn(
        "incoming_amount_event",
        F.lit(None).cast(
            transactions.schema["amount_paid_decimal"].dataType
        )
    )
)

# Create incoming events using the receiver's bank and account.
incoming_rows = (
    non_self_transfers
    .select(
        F.lit(None).cast("long").alias("source_row_number"),
        F.col("To Bank").alias("bank"),
        F.col("receiver_account_id").alias("account_id"),
        F.col("Receiving Currency").alias("Payment Currency"),
        F.col("event_timestamp_utc").cast("long").alias("event_seconds"),
        F.lit(1).alias("is_incoming_event"),
        F.col("amount_received_decimal").alias("incoming_amount_event")
    )
)

# Combine outgoing scoring rows and incoming events.
movement_events = outgoing_rows.unionByName(incoming_rows)

# Look at incoming events during the previous 24 hours.
incoming_window = (
    Window
    .partitionBy("bank", "account_id", "Payment Currency")
    .orderBy("event_seconds")
    .rangeBetween(-86400, -1)
)

movement_events = (
    movement_events
    .withColumn(
        "incoming_count_prior_24h",
        F.sum("is_incoming_event").over(incoming_window)
    )
    .withColumn(
        "incoming_amount_prior_24h",
        F.sum("incoming_amount_event").over(incoming_window)
    )
)

# Keep outgoing scoring rows and their incoming-funds features.
incoming_features = (
    movement_events
    .filter(F.col("source_row_number").isNotNull())
    .select(
        "source_row_number",
        "incoming_count_prior_24h",
        "incoming_amount_prior_24h"
    )
)

# Attach the new features to the existing scoring features.
scoring_features = (
    scoring_features
    .join(incoming_features, on="source_row_number", how="left")
    .fillna({
        "incoming_count_prior_24h": 0,
        "incoming_amount_prior_24h": 0
    })
)

# Compare the current outgoing amount with the amount received
# during the previous 24 hours.
# The ratio is null when no incoming amount exists.
scoring_features = scoring_features.withColumn(
    "outgoing_to_incoming_ratio",
    F.when(
        F.col("incoming_amount_prior_24h") > 0,
        F.col("amount_paid_decimal").cast("double") /
        F.col("incoming_amount_prior_24h").cast("double")
    ).otherwise(F.lit(None).cast("double"))
)

print("Incoming-funds movement features calculated.")


# --------------------------------------------------
# 8. Calculate suspiciousness score and reasons
# --------------------------------------------------

scoring_features = (
    scoring_features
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
        "suspiciousness_score",
        F.col("frequent_payments_flag") * 30 +
        F.col("new_payee_flag") * 40 +
        F.col("rapid_movement_flag") * 30
    )
    .withColumn(
        "scoring_reasons",
        F.concat_ws(
            "; ",
            F.when(
                F.col("frequent_payments_flag") == 1,
                F.lit("Frequent payments in previous 24 hours")
            ),
            F.when(
                F.col("new_payee_flag") == 1,
                F.lit("Multiple new payees in previous 24 hours")
            ),
            F.when(
                F.col("rapid_movement_flag") == 1,
                F.lit("High outgoing-to-prior-incoming ratio")
            )
        )
    )
)

print("Suspiciousness scores and reasons calculated.")

# --------------------------------------------------
# 9. Save scoring features
# --------------------------------------------------

(
    scoring_features
    .write
    .mode("overwrite")
    .partitionBy("event_date")
    .parquet(FEATURES_PATH)
)

print("Scoring features saved successfully.")

spark.stop()