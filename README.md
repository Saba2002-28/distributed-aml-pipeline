# Distributed AML Transaction Processing Pipeline

A distributed data engineering pipeline for processing financial transactions and generating prioritized Anti-Money Laundering (AML) review queues using Apache Spark and Apache Airflow.

## Project Overview

This project aims to design and implement a distributed AML transaction processing system that processes large-scale financial transaction data, applies data quality and suspicious activity detection rules, and produces daily review queues for AML analysts.

The pipeline follows a **Medallion Architecture** consisting of Bronze, Silver, and Gold processing layers. Apache Spark is used for data processing, while Apache Airflow manages workflow orchestration and scheduled execution.

## Objectives

- Process the complete financial transaction dataset without sampling.
- Preserve raw data and maintain transaction-level traceability.
- Validate and transform financial records using explicit data types and quality rules.
- Generate daily bank summaries and currency-specific analytics.
- Identify potentially suspicious transactions using configurable scoring rules.
- Produce a prioritized review queue for AML analysts.
- Support reliable, reproducible, and auditable pipeline execution.
- Evaluate distributed processing performance across different worker configurations.

## Dataset

**IBM HI-Small_Trans**

| Property | Description |
|---|---|
| Source | IBM AML transaction dataset |
| Total transactions | 5,078,345 |
| Time range | September 1–18, 2022 |
| Original columns | 11 |
| Timestamp interpretation | UTC |
| Currency types | 15 receiving and payment currencies |

The original dataset is not included in this repository. It must be obtained separately and placed in the `data/` directory.

## Architecture

The pipeline is designed around three processing layers:

### Bronze — Raw Data Ingestion
- Preserve original transaction records.
- Record ingestion metadata and file checksums.
- Generate source row identifiers.
- Detect duplicate file deliveries without removing genuine identical transactions.

### Silver — Data Validation and Transformation
- Apply an explicit data schema.
- Validate transaction records and data types.
- Preserve account identifiers and leading zeros.
- Handle monetary values using decimal types.
- Quarantine invalid records with rejection reasons.
- Reconcile transaction amounts separately by currency.

### Gold — Analytics and AML Review Queue
- Generate daily bank and currency summaries.
- Calculate transaction suspiciousness scores.
- Rank outgoing transactions for analyst review.
- Produce a prioritized queue with scores, reasons, and source references.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Application and pipeline development |
| Apache Spark 3.5.10 | Distributed data processing |
| Apache Airflow 3.4.1 | Workflow orchestration |
| Docker | Containerized execution |
| Git | Version control |
| GitHub | Source code hosting and project history |

## Repository Structure

```text
distributed-aml-pipeline/
│
├── config/             # Pipeline configuration
├── dags/               # Airflow DAG definitions
├── data/
│   ├── bronze/         # Bronze data outputs
│   ├── silver/         # Silver data outputs
│   └── gold/           # Gold data outputs
├── docs/               # Documentation and experiment results
├── src/
│   ├── bronze/         # Raw ingestion
│   ├── silver/         # Validation and transformation
│   └── gold/           # Analytics and review queue
├── tests/              # Pipeline tests
│
├── download_dataset.py
├── inspect_dataset.py
├── .gitignore
└── README.md
```

## Reproducibility and Data Management

The project uses Git for source code version control and maintains a development history through incremental commits.

Raw transaction data and generated processing outputs are excluded from the GitHub repository to avoid uploading large datasets and intermediate files.
