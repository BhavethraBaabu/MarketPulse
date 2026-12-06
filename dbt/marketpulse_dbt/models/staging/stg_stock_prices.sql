SELECT
    ticker,
    date,
    open,
    high,
    low,
    close,
    adj_close,
    volume,
    ingested_at
FROM {{ source('marketpulse', 'stock_prices') }}
WHERE ticker IS NOT NULL
  AND date IS NOT NULL
