
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("Evaluate-AML-Scoring")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

FEATURES_PATH = "data/gold/scoring_features"
SILVER_PATH = "data/silver/transactions"
OUTPUT_PATH = "data/gold/evaluation_results/ranked_transactions"

EVALUATION_DATES = [
    "2022-09-16",
    "2022-09-17",
    "2022-09-18"
]

try:
    # --------------------------------------------------
    # 1. Read Gold scoring features
    # --------------------------------------------------

    features = (
        spark.read.parquet(FEATURES_PATH)
        .filter(
            F.col("event_date").cast("string").isin(
                EVALUATION_DATES
            )
        )
    )

    # --------------------------------------------------
    # 2. Read Silver evaluation labels
    # --------------------------------------------------

    labels = (
        spark.read.parquet(SILVER_PATH)
        .filter(
            F.col("event_date").cast("string").isin(
                EVALUATION_DATES
            )
        )
        .filter(F.col("is_valid") == True)
        .filter(F.col("amount_paid_decimal") > 0)
        .select(
            "source_row_number",
            F.col("Is Laundering").cast("int").alias("label")
        )
    )

    # --------------------------------------------------
    # 3. Join scores with evaluation labels
    # --------------------------------------------------

    evaluation = features.join(
        labels,
        on="source_row_number",
        how="inner"
    )

    total_rows = evaluation.count()

    null_labels = evaluation.filter(
        F.col("label").isNull()
    ).count()

    invalid_labels = evaluation.filter(
        ~F.col("label").isin(0, 1)
    ).count()

    print("\n===== EVALUATION DATA VALIDATION =====")
    print("Joined evaluation rows:", total_rows)
    print("Null labels:", null_labels)
    print("Invalid labels:", invalid_labels)

    if total_rows != 80 or null_labels != 0 or invalid_labels != 0:
        raise ValueError("Evaluation data validation failed.")

    # --------------------------------------------------
    # 4. Rank transactions separately for each day
    # --------------------------------------------------

    ranking_window = (
        Window
        .partitionBy("event_date")
        .orderBy(
            F.col("suspiciousness_score").desc(),
            F.col("source_row_number").asc()
        )
    )

    ranked = evaluation.withColumn(
        "daily_rank",
        F.row_number().over(ranking_window)
    )

    print("\n===== TRANSACTION COUNTS BY DAY =====")

    (
        ranked.groupBy("event_date")
        .agg(
            F.count("*").alias("transactions"),
            F.sum("label").alias("actual_laundering")
        )
        .orderBy("event_date")
        .show(truncate=False)
    )

    # --------------------------------------------------
    # 5. Evaluate Top 20 and Top 50 per day
    # --------------------------------------------------

    all_metrics = {}

    for capacity in [20, 50]:

        selected = ranked.filter(
            F.col("daily_rank") <= capacity
        )

        daily_metrics = (
            selected.groupBy("event_date")
            .agg(
                F.count("*").alias("selected"),
                F.sum(
                    F.when(F.col("label") == 1, 1).otherwise(0)
                ).alias("TP"),
                F.sum(
                    F.when(F.col("label") == 0, 1).otherwise(0)
                ).alias("FP")
            )
        )

        actual_positives = (
            ranked.groupBy("event_date")
            .agg(
                F.sum("label").alias("actual_positives")
            )
        )

        results = (
            actual_positives
            .join(daily_metrics, on="event_date", how="left")
            .fillna({
                "selected": 0,
                "TP": 0,
                "FP": 0
            })
            .withColumn(
                "FN",
                F.col("actual_positives") - F.col("TP")
            )
            .withColumn(
                "precision",
                F.when(
                    F.col("selected") > 0,
                    F.col("TP") / F.col("selected")
                ).otherwise(F.lit(0.0))
            )
            .withColumn(
                "recall",
                F.when(
                    F.col("actual_positives") > 0,
                    F.col("TP") / F.col("actual_positives")
                ).otherwise(F.lit(None).cast("double"))
            )
            .orderBy("event_date")
        )

        print(f"\n===== TOP {capacity} PER DAY =====")

        results.show(truncate=False)

        # Aggregate metrics across all three days
        totals = results.agg(
            F.sum("selected").alias("selected"),
            F.sum("actual_positives").alias("actual_positives"),
            F.sum("TP").alias("TP"),
            F.sum("FP").alias("FP"),
            F.sum("FN").alias("FN")
        ).first()

        selected_count = totals["selected"]
        actual_count = totals["actual_positives"]
        tp = totals["TP"]
        fp = totals["FP"]
        fn = totals["FN"]

        precision = tp / selected_count if selected_count else 0
        recall = tp / actual_count if actual_count else None

        all_metrics[capacity] = {
            "selected": selected_count,
            "actual_positives": actual_count,
            "TP": tp,
            "FP": fp,
            "FN": fn,
            "precision": precision,
            "recall": recall
        }

        print(f"\n===== TOP {capacity} AGGREGATE =====")
        print("Selected transactions:", selected_count)
        print("Actual laundering transactions:", actual_count)
        print("True positives:", tp)
        print("False positives:", fp)
        print("False negatives:", fn)
        print(f"Precision: {precision:.4f}")
        print(
            f"Recall: {recall:.4f}"
            if recall is not None
            else "Recall: undefined (no actual positives)"
        )

    # --------------------------------------------------
    # 6. Compare queue capacities
    # --------------------------------------------------

    print("\n===== TOP 20 VS TOP 50 COMPARISON =====")

    for capacity in [20, 50]:
        m = all_metrics[capacity]

        print(
            f"Top {capacity}: "
            f"Precision={m['precision']:.4f}, "
            f"Recall={m['recall'] if m['recall'] is not None else 'N/A'}, "
            f"False Positives={m['FP']}"
        )

    # --------------------------------------------------
    # 7. Find one false positive for investigation
    # --------------------------------------------------

    false_positive = (
        ranked
        .filter(
            (F.col("daily_rank") <= 20) &
            (F.col("label") == 0)
        )
        .orderBy("event_date", "daily_rank")
        .limit(1)
    )

    if false_positive.count() == 0:
        false_positive = (
            ranked
            .filter(
                (F.col("daily_rank") <= 50) &
                (F.col("label") == 0)
            )
            .orderBy("event_date", "daily_rank")
            .limit(1)
        )

    print("\n===== FALSE POSITIVE EXAMPLE =====")

    false_positive.select(
        "event_date",
        "source_row_number",
        "daily_rank",
        "suspiciousness_score",
        "prior_24h",
        "new_payees_prior_24h",
        "outgoing_to_incoming_ratio",
        "frequent_payments_flag",
        "new_payee_flag",
        "rapid_movement_flag",
        "scoring_reasons",
        "label"
    ).show(truncate=False)

    # --------------------------------------------------
    # 8. Save ranked evaluation dataset
    # --------------------------------------------------

    (
        ranked
        .write
        .mode("overwrite")
        .parquet(OUTPUT_PATH)
    )

    print("\nEvaluation results saved to:", OUTPUT_PATH)
    print("\n===== EVALUATION COMPLETED =====")

finally:
    spark.stop()
