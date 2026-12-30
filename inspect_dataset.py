import csv
from collections import Counter
from datetime import datetime

INPUT_PATH = "data/HI-Small_Trans.csv"

timestamp_min = None
timestamp_max = None

receiving_currencies = Counter()
payment_currencies = Counter()

different_currency_count = 0
total_rows = 0
invalid_timestamps = 0

print("Inspecting the complete dataset...\n")

with open(INPUT_PATH, "r", encoding="utf-8-sig", newline="") as file:
    reader = csv.DictReader(file)

    for row in reader:
        total_rows += 1

        # Inspect transaction timestamps
        try:
            timestamp = datetime.strptime(
                row["Timestamp"], "%Y/%m/%d %H:%M"
            )

            if timestamp_min is None or timestamp < timestamp_min:
                timestamp_min = timestamp

            if timestamp_max is None or timestamp > timestamp_max:
                timestamp_max = timestamp

        except ValueError:
            invalid_timestamps += 1

        # Count currencies
        receiving_currencies[row["Receiving Currency"]] += 1
        payment_currencies[row["Payment Currency"]] += 1

        if row["Receiving Currency"] != row["Payment Currency"]:
            different_currency_count += 1

print("========== DATASET SUMMARY ==========")
print(f"Total transactions: {total_rows:,}")

print("\n========== TIMESTAMP INFORMATION ==========")
print("Earliest transaction:", timestamp_min)
print("Latest transaction:", timestamp_max)
print("Invalid timestamps:", invalid_timestamps)
print("Timezone interpretation: UTC (as required by assignment)")

print("\n========== RECEIVING CURRENCIES ==========")
for currency, count in receiving_currencies.most_common():
    print(f"{currency}: {count:,}")

print("\n========== PAYMENT CURRENCIES ==========")
for currency, count in payment_currencies.most_common():
    print(f"{currency}: {count:,}")

print("\n========== CURRENCY DIFFERENCES ==========")
print("Transactions with different paid and received currencies:",
      f"{different_currency_count:,}")

print("\nInspection completed!")