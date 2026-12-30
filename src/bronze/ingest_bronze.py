import hashlib
import json
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, Row
from pyspark.sql.functions import col, concat, count, lit, max, min
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
)


# --------------------------------------------------
# 1. Project paths and source file
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]

INPUT_FILE = PROJECT_ROOT / "data" / "HI-Small_Trans.csv"
BRONZE_ROOT = PROJECT_ROOT / "data" / "bronze"

DELIVERIES_DIR = BRONZE_ROOT / "deliveries"
METADATA_DIR = BRONZE_ROOT / "_metadata"
MANIFEST_FILE = METADATA_DIR / "deliveries.jsonl"


# --------------------------------------------------
# 2. Calculate SHA-256 without loading the whole file
# --------------------------------------------------

def calculate_sha256(file_path):
    sha256 = hashlib.sha256()

    with open(file_path, "rb") as file:
        while True:
            chunk = file.read(8 * 1024 * 1024)

            if not chunk:
                break

            sha256.update(chunk)

    return sha256.hexdigest()


# --------------------------------------------------
# 3. Check whether this file was already delivered
# --------------------------------------------------

def is_duplicate_delivery(checksum):
    if not MANIFEST_FILE.exists():
        return False

    with open(MANIFEST_FILE, "r", encoding="utf-8") as manifest:
        for line in manifest:
            if not line.strip():
                continue

            record = json.loads(line)

            if record.get("sha256") == checksum:
                return True

    return False


# --------------------------------------------------
# 4. Main ingestion process
# --------------------------------------------------

def main():

    if not INPUT_FILE.is_file():
        print(f"ERROR: Input file not found: {INPUT_FILE}")
        sys.exit(1)

    DELIVERIES_DIR.mkdir(parents=True, exist_ok=True)
    METADATA_DIR.mkdir(parents=True, exist_ok=True)

    print("Calculating source file SHA-256...")
    checksum = calculate_sha256(INPUT_FILE)

    print(f"Source file: {INPUT_FILE.name}")
    print(f"SHA-256: {checksum}")

    if is_duplicate_delivery(checksum):
        print("\nDUPLICATE DELIVERY DETECTED.")
        print("This exact file has already been ingested.")
        print("No additional Bronze data was written.")
        return

    delivery_timestamp = datetime.now(timezone.utc)
    delivery_timestamp_text = delivery_timestamp.isoformat()

    final_output = DELIVERIES_DIR / checksum

    if final_output.exists():
        print("ERROR: Bronze output exists but is not recorded in the manifest.")
        print("Stopping to avoid overwriting existing data.")
        sys.exit(1)

    staging_output = DELIVERIES_DIR / f".staging_{uuid.uuid4().hex}"

    # --------------------------------------------------
    # 5. Define the original CSV schema
    # --------------------------------------------------

    original_schema = StructType([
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
    ])

    # --------------------------------------------------
    # 6. Start Spark and read the complete CSV
    # --------------------------------------------------

    spark = (
        SparkSession.builder
        .appName("Distributed-AML-Bronze-Ingestion")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        print("\nReading the complete CSV file with Spark...")

        raw_df = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "false")
            .option("mode", "FAILFAST")
            .option("multiLine", "false")
            .schema(original_schema)
            .csv(str(INPUT_FILE))
        )

        # Assign a unique 1-based source row number.
        indexed_rdd = raw_df.rdd.zipWithIndex().map(
            lambda pair: Row(
                *list(pair[0]),
                int(pair[1]) + 1
            )
        )

        indexed_schema = original_schema.add(
            StructField("source_row_number", LongType(), False)
        )

        indexed_df = spark.createDataFrame(
            indexed_rdd,
            schema=indexed_schema
        )

        # Add source and delivery metadata.
        bronze_df = (
            indexed_df
            .withColumn(
                "source_row_id",
                concat(
                    lit(checksum + ":"),
                    col("source_row_number").cast("string")
                )
            )
            .withColumn("source_file_name", lit(INPUT_FILE.name))
            .withColumn("source_file_sha256", lit(checksum))
            .withColumn(
                "delivery_timestamp",
                lit(delivery_timestamp.replace(tzinfo=None))
            )
        )

        # --------------------------------------------------
        # 7. Validate source row numbering and count
        # --------------------------------------------------

        print("\nValidating source rows...")

        stats = bronze_df.agg(
            count("*").alias("row_count"),
            min("source_row_number").alias("minimum_row"),
            max("source_row_number").alias("maximum_row")
        ).first()

        row_count = stats["row_count"]

        if row_count == 0:
            raise ValueError("The source CSV contains no transaction rows.")

        if stats["minimum_row"] != 1 or stats["maximum_row"] != row_count:
            raise ValueError("Source row numbering validation failed.")

        print(f"Validated transaction rows: {row_count:,}")

        # --------------------------------------------------
        # 8. Write Bronze Parquet data
        # --------------------------------------------------

        print("\nWriting Bronze Parquet data...")

        bronze_df.write \
            .mode("errorifexists") \
            .parquet(str(staging_output))

        # Move completed output to its permanent location.
        os.rename(staging_output, final_output)

        # --------------------------------------------------
        # 9. Record successful delivery in the manifest
        # --------------------------------------------------

        manifest_record = {
            "sha256": checksum,
            "source_file_name": INPUT_FILE.name,
            "file_size_bytes": INPUT_FILE.stat().st_size,
            "delivery_timestamp": delivery_timestamp_text,
            "row_count": row_count,
            "output_path": str(final_output.relative_to(PROJECT_ROOT)),
            "status": "SUCCESS"
        }

        with open(MANIFEST_FILE, "a", encoding="utf-8") as manifest:
            manifest.write(
                json.dumps(manifest_record, ensure_ascii=False) + "\n"
            )

        print("\nBRONZE INGESTION COMPLETED SUCCESSFULLY.")
        print(f"Rows written: {row_count:,}")
        print(f"Output directory: {final_output}")
        print(f"Manifest: {MANIFEST_FILE}")

    except Exception:
        # Do not leave an incomplete staging directory behind.
        if staging_output.exists():
            import shutil
            shutil.rmtree(staging_output)

        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    main()