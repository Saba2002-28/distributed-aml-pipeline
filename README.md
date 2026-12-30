\# Distributed AML Transaction Processing Pipeline



\## Overview



This project implements a distributed Anti-Money Laundering (AML) transaction processing pipeline using Apache Spark and Apache Airflow.



The goal is to process financial transaction data, identify potentially suspicious transactions, and generate a daily review queue for AML analysts.



\## Dataset



The project uses the complete IBM HI-Small\_Trans dataset.



\- \*\*Source:\*\* IBM AML transaction dataset

\- \*\*Transactions:\*\* 5,078,345

\- \*\*Time range:\*\* September 1–18, 2022

\- \*\*Original columns:\*\* 11

\- \*\*Timestamp interpretation:\*\* UTC

\- \*\*Currencies:\*\* 15 receiving and payment currencies



The raw dataset is not included in this repository.



\## Planned Architecture



The pipeline is organized into three processing layers:



\- \*\*Bronze:\*\* Preserve raw transaction records and ingestion metadata.

\- \*\*Silver:\*\* Validate, clean, type, and prepare transaction records.

\- \*\*Gold:\*\* Generate daily summaries and a prioritized AML analyst review queue.



Apache Spark will handle distributed data processing, while Apache Airflow will orchestrate the daily pipeline.



\## Technologies



\- Python

\- Apache Spark 3.5.10

\- Apache Airflow 3.4.1

\- Docker

\- Git and GitHub



\## Project Status



Initial project setup and dataset inspection completed. Pipeline implementation is in progress.



\## Repository Structure



The project directory structure and implementation details will be documented as development progresses.

