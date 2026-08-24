-- staging model to read raw parquet from data lake (MinIO)

WITH raw_ticks AS (
    SELECT *
    FROM read_parquet('s3://market-data-lakehouse/raw/*/*/*/*/*/*.parquet', hive_partitioning=1)
),

deduplicated AS (
    SELECT DISTINCT
        trade_id,
        symbol,
        price,
        quantity,
        timestamp as trade_time_ms,
        -- duckDB timestamp conversion from ms
        to_timestamp(timestamp / 1000) AS trade_timestamp,
        is_buyer_maker,
        year,
        month,
        day,
        hour
    FROM raw_ticks
)

SELECT * FROM deduplicated
