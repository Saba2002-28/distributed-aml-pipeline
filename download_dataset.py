import csv
import os
from datasets import load_dataset

DATASET_ID = "eexzzm/IBM-Transactions-for-Anti-Money-Laundering-HI-Small-Trans"
OUTPUT_PATH = "data/HI-Small_Trans.csv"

print("Loading the complete dataset in streaming mode...")

ds = load_dataset(
    DATASET_ID,
    split="train",
    streaming=True
)

os.makedirs("data", exist_ok=True)

count = 0

with open(OUTPUT_PATH, "w", newline="", encoding="utf-8-sig") as file:
    writer = None

    for row in ds:
        if writer is None:
            columns = list(row.keys())
            writer = csv.DictWriter(file, fieldnames=columns)
            writer.writeheader()
            print("Dataset columns:", columns)

        writer.writerow(row)
        count += 1

        if count % 100000 == 0:
            print(f"Downloaded {count:,} rows...")

print("\nDataset download completed!")
print(f"Total rows: {count:,}")
print(f"Output: {OUTPUT_PATH}")