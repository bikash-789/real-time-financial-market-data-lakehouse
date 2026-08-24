# Real-Time Financial Market Data Lakehouse

This project is a real-time financial market data pipeline built using Kafka, Apache Spark, Redis, MinIO(use for raw storage like S3), Apache Airflow, dbt and DuckDB.

The main goal of this project is to collect real-time market data, process it using Spark Structured Streaming, store raw data in a data lake, and create useful market analytics such as OHLCV and VWAP.

## Architecture
```text
Market Data
     |
     v
   Kafka
     |
     v
Spark Structured Streaming
     |
     +----------------------+
     |                      |
     v                      v
   MinIO                  Redis
  Raw Data             OHLCV + VWAP
     |
     v
    dbt
     |
     v
   DuckDB