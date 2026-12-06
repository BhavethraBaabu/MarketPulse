SELECT
    ticker,
    date,
    close,
    previous_close,
    daily_return_pct,
    moving_avg_7,
    moving_avg_30,
    volatility_30d_pct,
    volume_zscore,
    volume_anomaly,
    highest_close_rank,
    lowest_close_rank,
    calculated_at
FROM {{ ref('stg_stock_daily_metrics') }}
