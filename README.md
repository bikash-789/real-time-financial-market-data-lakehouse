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
```

## Data
For this project, I have used free Bitcoin WebSocket data to simulate real-time market data.

The data contains information such as:
* Trade ID
* Symbol
* Price
* Quantity
* Timestamp
* Buyer maker information

## Running the Project

The project uses Docker Compose to run the required services such as Kafka, Zookeeper, Redis, MinIO, PostgreSQL and Airflow.

To start all containers:

```bash
docker compose up
```

## Further changes I would like to make:
* add schema evolution handling
* add more data quality checks
* add more market anyaltics (such as 15,30,45 mins VWAP)
* visual representations of analytical data (e.g. VWAP, OHLVC)