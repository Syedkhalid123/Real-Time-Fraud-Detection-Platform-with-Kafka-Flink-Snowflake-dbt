{{ config(materialized='table') }}

SELECT
    user_id,
    DATE_TRUNC('minute', event_time) AS minute_window,
    COUNT(*) AS tx_count,
    SUM(amount) AS total_amount,
    MAX(amount) AS max_tx_amount
FROM {{ ref('fact_events') }}
GROUP BY user_id, minute_window
HAVING COUNT(*) >= 5 OR SUM(amount) > 50000
