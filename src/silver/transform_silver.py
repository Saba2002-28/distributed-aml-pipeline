
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    concat_ws,
    expr,
    lit,
    sum,
    to_date,
    to_timestamp,
    trim,
    when,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType,
)


# --------------------------------------------------
# 1. Spark session configuration
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("AML-Silver-Transformation")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# --------------------------------------------------
# 2. Paths
# --------------------------------------------------

BRONZE_PATH = (
    "data/bronze/deliveries/"
    "2e7181f6f9dc92964d5c6a6388d58916e40c36658a5d9c56ad38234142732bfc"
)

SILVER_PATH = "data/silver/transactions"


# --------------------------------------------------
# 3. Explicit Bronze schema
# --------------------------------------------------

bronze_schema = StructType([
    StructField("Timestamp", StringType(), True),
    StructField("From Bank", StringType(), True),
    StructField("Account", StringType(), True),
    StructField("To Bank", StringType(), True),
    StructField("Account.1", StringType(), True),
    StructField("Amount Received", StringType(), True),
    StructField("Receiving Currency", StringType(), True),
    StructField("Amount Paid", StringType(), True),
    StructField("Payment Currency", StringType(), True),
    StructField("Payment Format", StringType(), True),
    StructField("Is Laundering", StringType(), True),
    StructField("source_row_number", LongType(), True),
    StructField("source_row_id", StringType(), True),
    StructField("source_file_name", StringType(), True),
    StructField("source_file_sha256", StringType(), True),
    StructField("delivery_timestamp", TimestampType(), True),
])


# --------------------------------------------------
# 4. Read Bronze data
# --------------------------------------------------

bronze_df = (
    spark.read
    .schema(bronze_schema)
    .parquet(BRONZE_PATH)
)


# --------------------------------------------------
# 5. Create Silver transformation columns
# --------------------------------------------------

silver_df = (
    bronze_df

    # Parse transaction event timestamp as UTC
    .withColumn(
        "event_timestamp_utc",
        to_timestamp(col("Timestamp"), "yyyy/MM/dd HH:mm")
    )

    # Separate event date and delivery date
    .withColumn(
        "event_date",
        to_date(col("event_timestamp_utc"))
    )
    .withColumn(
        "delivery_date",
        to_date(col("delivery_timestamp"))
    )

    # Create unique sender and receiver account identities
    .withColumn(
        "sender_account_id",
        when(
            col("From Bank").isNotNull()
            & col("Account").isNotNull()
            & (trim(col("From Bank")) != "")
            & (trim(col("Account")) != ""),
            concat_ws(":", trim(col("From Bank")), trim(col("Account")))
        )
    )
    .withColumn(
        "receiver_account_id",
        when(
            col("To Bank").isNotNull()
            & col("`Account.1`").isNotNull()
            & (trim(col("To Bank")) != "")
            & (trim(col("`Account.1`")) != ""),
            concat_ws(":", trim(col("To Bank")), trim(col("`Account.1`")))
        )
    )

    # Convert monetary amounts to decimal types
    .withColumn(
        "amount_received_decimal",
        expr("try_cast(trim(`Amount Received`) AS DECIMAL(38,18))")
    )
    .withColumn(
        "amount_paid_decimal",
        expr("try_cast(trim(`Amount Paid`) AS DECIMAL(38,18))")
    )
)



# --------------------------------------------------
# 6. Validate Silver records
# --------------------------------------------------

silver_df = silver_df.withColumn(
    "validation_errors",
    concat_ws(
        " | ",

        when(
            col("event_timestamp_utc").isNull(),
            lit("Invalid or missing transaction timestamp")
        ),

        when(
            col("sender_account_id").isNull(),
            lit("Missing sender bank or account ID")
        ),

        when(
            col("receiver_account_id").isNull(),
            lit("Missing receiver bank or account ID")
        ),

        when(
            col("amount_received_decimal").isNull(),
            lit("Invalid or missing received amount")
        ),

        when(
            col("amount_paid_decimal").isNull(),
            lit("Invalid or missing paid amount")
        ),

        when(
            col("`Receiving Currency`").isNull()
            | (trim(col("`Receiving Currency`")) == ""),
            lit("Missing receiving currency")
        ),

        when(
            col("`Payment Currency`").isNull()
            | (trim(col("`Payment Currency`")) == ""),
            lit("Missing payment currency")
        ),

        when(
            col("`Payment Format`").isNull()
            | (trim(col("`Payment Format`")) == ""),
            lit("Missing payment format")
        ),

        when(
            col("`Is Laundering`").isNull()
            | (~trim(col("`Is Laundering`")).isin("0", "1")),
            lit("Invalid laundering label")
        ),
    )
).withColumn(
    "is_valid",
    col("validation_errors") == ""
)


# --------------------------------------------------
# 7. Validation summary
# --------------------------------------------------

print("\n===== VALIDATION RESULTS =====")

total_rows = silver_df.count()

accepted_rows = silver_df.filter(
    col("is_valid")
).count()

rejected_rows = silver_df.filter(
    ~col("is_valid")
).count()

print("Total rows:", total_rows)
print("Accepted rows:", accepted_rows)
print("Rejected rows:", rejected_rows)

print("\n===== VALIDATION CHECK =====")

print(
    "Row counts reconcile:",
    total_rows == accepted_rows + rejected_rows
)

print("\n===== INVALID ROW SAMPLES =====")

silver_df.filter(
    ~col("is_valid")
).select(
    "source_row_number",
    "source_row_id",
    "validation_errors"
).show(20, truncate=False)

# --------------------------------------------------
# 8. Create quarantine dataset
# --------------------------------------------------

QUARANTINE_PATH = "data/quarantine/transactions"

quarantine_df = silver_df.filter(
    ~col("is_valid")
)

quarantine_df.write \
    .mode("overwrite") \
    .parquet(QUARANTINE_PATH)

print("\n===== QUARANTINE DATASET =====")
print("Quarantine path:", QUARANTINE_PATH)
print("Quarantined rows:", rejected_rows)


# --------------------------------------------------
# 9. Reconcile outgoing and incoming amounts
# --------------------------------------------------

valid_df = silver_df.filter(
    col("is_valid")
)

print("\n===== OUTGOING AMOUNTS BY CURRENCY =====")

outgoing_reconciliation = valid_df.groupBy(
    "Payment Currency"
).agg(
    sum("amount_paid_decimal").alias("total_amount_paid"),
    count("*").alias("transaction_count")
).orderBy("Payment Currency")

outgoing_reconciliation.show(100, truncate=False)


print("\n===== INCOMING AMOUNTS BY CURRENCY =====")

incoming_reconciliation = valid_df.groupBy(
    "Receiving Currency"
).agg(
    sum("amount_received_decimal").alias("total_amount_received"),
    count("*").alias("transaction_count")
).orderBy("Receiving Currency")

incoming_reconciliation.show(100, truncate=False)


print("\n===== SILVER SCHEMA =====")
silver_df.printSchema()


# --------------------------------------------------
# 10. Save Silver dataset partitioned by event date
# --------------------------------------------------

silver_output_df = silver_df.filter(
    col("is_valid")
)

silver_output_df.write \
    .mode("overwrite") \
    .partitionBy("event_date") \
    .parquet(SILVER_PATH)

print("\n===== SILVER DATASET SAVED =====")
print("Silver path:", SILVER_PATH)
print("Saved rows:", accepted_rows)


spark.stop()
