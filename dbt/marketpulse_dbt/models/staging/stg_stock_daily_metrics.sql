SELECT
    ticker,
    date,
    close,
    previous_close,
    next_close,
    daily_return_pct,
    moving_avg_7,
    moving_avg_30,
    volatility_30d_pct,
    avg_volume_prev_30d,
    volume_stddev_prev_30d,
    volume_zscore,
    volume_anomaly,
    row_num,
    highest_close_rank,
    lowest_close_rank,
    calculated_at
FROM {{ source('marketpulse', 'stock_daily_metrics') }}
WHERE ticker IS NOT NULL
  AND date IS NOT NULL
