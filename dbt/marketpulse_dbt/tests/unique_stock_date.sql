SELECT
    ticker,
    date,
    COUNT(*) AS record_count
FROM {{ ref('fct_stock_daily_metrics') }}
GROUP BY ticker, date
HAVING COUNT(*) > 1
