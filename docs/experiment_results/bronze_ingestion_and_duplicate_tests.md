\# Bronze Ingestion and Duplicate Handling — Experiment Results



\## 1. Full Dataset Ingestion



\- Input file: `HI-Small\_Trans.csv`

\- Original file size: 466,299,507 bytes

\- SHA-256: `2e7181f6f9dc92964d5c6a6388d58916e40c36658a5d9c56ad38234142732bfc`

\- Transaction rows read and written: 5,078,345

\- Delivery timestamp (UTC): `2026-12-30T17:40:41.254910+00:00`

\- Storage format: Parquet

\- Output directory: `data/bronze/deliveries/2e7181f6f9dc92964d5c6a6388d58916e40c36658a5d9c56ad38234142732bfc`

\- Result: SUCCESS



The complete dataset was ingested without sampling. The output contained four Parquet data files and a `\_SUCCESS` marker.



\## 2. Duplicate File Delivery Test



A copy of the original dataset was created under the filename `HI-Small\_Trans\_duplicate\_test.csv`.



Both files produced the same SHA-256 checksum:



`2e7181f6f9dc92964d5c6a6388d58916e40c36658a5d9c56ad38234142732bfc`



The ingestion script detected the duplicate based on the checksum, despite the different filename.



Result:

\- Duplicate delivery detected.

\- No additional Bronze data was written.

\- The delivery manifest remained at one successful record.



\## 3. Genuine Identical Transaction Test



An isolated test CSV containing two identical transaction records was ingested.



Test input: `data/bronze\_test/identical\_transactions.csv`



Verification results:

\- Total stored rows: 2

\- Distinct original transactions: 1

\- Source row identities: 1 and 2



Result: SUCCESS. Both identical transactions were preserved as separate records with distinct source row identities.



\## 4. Conclusion



Bronze ingestion successfully processed the complete dataset, recorded delivery metadata and file checksum, detected repeated delivery of the same file, and preserved genuine identical transactions. All three experiments completed successfully.
