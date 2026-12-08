# Financial Data Engineering Pipeline (PySpark)

A multi-layered **Medallion Architecture (Bronze, Silver, Gold)** data processing pipeline built with **Apache Spark (PySpark)**. This project ingests raw financial datasets across multiple file formats, cleans and joins the records, and produces analytics-ready insights.

## Project Structure

```text
finance_data/
├── data/
│   ├── transactions.csv      # Raw transaction records (CSV)
│   ├── accounts.json         # Customer account details (JSON)
│   ├── fraud_alerts.json     # Flagged fraud alert logs (JSON)
│   └── loans.avro            # Customer loan records (Avro)
├── src/
│   ├── finance_data.py       # Main pipeline orchestrator
│   ├── bronze_data.py        # Raw data ingestion layer
│   ├── silver_data.py        # Data cleaning, transformation & joins
│   └── gold_data.py          # Business-level aggregations & analytics
└── main.py                   # Entry point
```

## Architecture Overview

1. **Bronze Layer (`bronze_data.py`)**: Ingests multi-format raw financial files (`CSV`, `JSON`, and `Avro`) into Spark DataFrames using `spark-avro` support.
2. **Silver Layer (`silver_data.py`)**: Cleans, standardizes, and enriches datasets using relational joins (`inner`, `left`, `left_anti`, `left_semi`, and `broadcast` joins) across transactions, accounts, loans, and fraud alerts.
3. **Gold Layer (`gold_data.py`)**: Generates curated analytical views and summary metrics for reporting and fraud/risk insights.

## Tech Stack

* **Language:** Python 3.10
* **Processing Engine:** Apache Spark / PySpark
* **Data Formats:** CSV, JSON, Apache Avro (`org.apache.spark:spark-avro`)

## How to Run

1. Ensure **Java (JDK/JRE)** and **Apache Spark / PySpark** are configured on your machine (along with `winutils.exe` if running on Windows).
2. Install PySpark:
   ```bash
   pip install pyspark
   ```
3. Run the main pipeline script:
   ```bash
   python src/finance_data.py
   ```
