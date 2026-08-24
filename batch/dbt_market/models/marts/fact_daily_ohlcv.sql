WITH daily_ticks AS (
    SELECT
        symbol,
        date_trunc('day', trade_timestamp) AS trade_date,
        price,
        quantity,
        trade_timestamp
    FROM {{ ref('stg_market_ticks') }}
),

daily_ohlcv AS (
    SELECT
        symbol,
        trade_date,
        first(price ORDER BY trade_timestamp) AS open_price,
        max(price) AS high_price,
        min(price) AS low_price,
        last(price ORDER BY trade_timestamp) AS close_price,
        sum(quantity) AS volume,
        -- VWAP = Sum(Price * Volume) / Sum(Volume)
        sum(price * quantity) / sum(quantity) AS daily_vwap
    FROM daily_ticks
    GROUP BY 1, 2
)

SELECT * FROM daily_ohlcv
